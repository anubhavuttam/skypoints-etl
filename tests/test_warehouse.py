from datetime import date

import duckdb
import pytest

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.redemptions import Redemption
from skypoints.staging import stage
from skypoints.warehouse import create_schema, load_members, load_redemptions, route_members


@pytest.fixture
def conn():
    connection = duckdb.connect(":memory:")
    create_schema(connection)
    yield connection
    connection.close()


def raw(member_id, country, feed=date(2024, 1, 15), record_no=2, name="Elena", **kw):
    values = dict.fromkeys(MEMBER_FIELDS)
    values.update(
        member_name=name,
        member_id=member_id,
        enrollment_date="20101012",
        last_flight_date="20231201",
        tier_code="GLD",
        country=country,
        dob="03051985",
        is_active="A",
    )
    values.update(kw)
    file = f"members_{feed:%Y%m%d}.txt"
    return RawMember("flat_file", file, record_no, feed, values)


def run(conn, run_id, *raws):
    staged = [stage(r) for r in raws]
    load_members(conn, run_id, raws, [], staged)
    return route_members(conn, run_id)


def where_is(conn, member_id):
    return conn.execute(
        "SELECT country FROM v_member_current WHERE member_id = ?", [member_id]
    ).fetchall()


class TestSchema:
    def test_creates_one_table_per_country(self, conn):
        tables = {t for (t,) in conn.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
        assert {
            "table_india",
            "table_usa",
            "table_australia",
            "table_canada",
            "table_philippines",
        } <= tables

    def test_is_idempotent(self, conn):
        create_schema(conn)


class TestRouting:
    def test_routes_each_member_to_its_country(self, conn):
        stats = run(
            conn, "r1", raw("1", "USA"), raw("2", "IND", record_no=3), raw("3", "AU", record_no=4)
        )
        assert stats.routed == {"table_usa": 1, "table_india": 1, "table_australia": 1}
        assert where_is(conn, "3") == [("AUS",)]

    def test_invalid_rows_stay_in_staging_only(self, conn):
        run(conn, "r1", raw("1", "USA", enrollment_date="2021-13-13"))
        assert where_is(conn, "1") == []
        errors = conn.execute("SELECT is_valid, dq_errors FROM stg_member").fetchone()
        assert errors[0] is False
        assert any("enrollment_date" in e for e in errors[1])

    def test_member_who_moved_lives_only_in_the_new_country(self, conn):
        run(conn, "r1", raw("1", "IND", feed=date(2024, 1, 15)))
        stats = run(conn, "r2", raw("1", "USA", feed=date(2024, 1, 16)))
        assert stats.moved == 1
        assert where_is(conn, "1") == [("USA",)]
        assert conn.execute("SELECT count(*) FROM table_india").fetchone()[0] == 0
        assert conn.execute(
            "SELECT country FROM member_registry WHERE member_id = '1'"
        ).fetchone() == ("USA",)

    def test_latest_record_wins_within_one_run(self, conn):
        stats = run(
            conn,
            "r1",
            raw("1", "IND", feed=date(2024, 1, 15)),
            raw("1", "USA", feed=date(2024, 1, 16)),
        )
        assert stats.superseded_in_run == 1
        assert where_is(conn, "1") == [("USA",)]

    def test_same_feed_later_line_wins(self, conn):
        run(
            conn,
            "r1",
            raw("1", "IND", record_no=2, last_flight_date="20231201"),
            raw("1", "USA", record_no=3, last_flight_date="20231201"),
        )
        assert where_is(conn, "1") == [("USA",)]

    def test_late_arriving_older_feed_does_not_overwrite(self, conn):
        run(conn, "r1", raw("1", "USA", feed=date(2024, 1, 16)))
        stats = run(conn, "r2", raw("1", "IND", feed=date(2024, 1, 10)))
        assert stats.skipped_out_of_order == 1
        assert where_is(conn, "1") == [("USA",)]

    def test_rerunning_a_feed_is_idempotent(self, conn):
        rows = (raw("1", "USA"), raw("2", "IND", record_no=3))
        run(conn, "r1", *rows)
        run(conn, "r2", *rows)
        assert conn.execute("SELECT count(*) FROM v_member_current").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM raw_member").fetchone()[0] == 2
        assert conn.execute("SELECT count(*) FROM stg_member").fetchone()[0] == 2

    def test_derived_columns_reach_the_target(self, conn):
        run(conn, "r1", raw("1", "USA", last_flight_date="20121013"))
        age, stale = conn.execute(
            "SELECT age, stale_member FROM table_usa WHERE member_id = '1'"
        ).fetchone()
        assert (age, stale) == (38, True)


class TestRedemptionJoin:
    def test_joins_valid_redemptions_to_current_member(self, conn):
        run(conn, "r1", raw("223457", "USA"))
        rows = [
            Redemption(
                "redemptions_20240115.json",
                1,
                "223457",
                date(2024, 1, 15),
                "RX1",
                date(2024, 1, 10),
                "AeroLink",
                12000,
                "COMPLETED",
            ),
            Redemption(
                "redemptions_20240115.json",
                1,
                "999",
                date(2024, 1, 15),
                "RX2",
                date(2024, 1, 10),
                "AeroLink",
                10,
                "COMPLETED",
            ),
            Redemption(
                "redemptions_20240115.json",
                1,
                "223457",
                date(2024, 1, 15),
                "RX3",
                date(2024, 1, 10),
                "AeroLink",
                -1,
                "COMPLETED",
                errors=["bad miles"],
            ),
        ]
        load_redemptions(conn, "r1", rows)
        joined = conn.execute(
            "SELECT txn_id, member_name, country, orphan_redemption "
            "FROM v_member_redemption ORDER BY txn_id"
        ).fetchall()
        assert joined == [("RX1", "Elena", "USA", False), ("RX2", None, None, True)]
