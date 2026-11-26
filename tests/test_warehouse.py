from datetime import date

import duckdb
import pytest

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.redemptions import Redemption
from skypoints.staging import stage
from skypoints.warehouse import (
    ReconciliationIssue,
    check_invariants,
    create_schema,
    load_members,
    load_redemptions,
    reconcile_staging,
    route_members,
)


@pytest.fixture
def conn():
    connection = duckdb.connect(":memory:")
    create_schema(connection)
    yield connection
    connection.close()


def raw(member_id, country, feed=date(2024, 1, 15), record_no=2, name="Elena", file=None, **kw):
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
    file = file or f"members_{feed:%Y%m%d}.txt"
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


class TestReconciliation:
    """Raw vs staging checks, aimed at the defects in the brief's staging table."""

    def five_rows(self, conn):
        rows = [raw(str(223457 + i), "USA", record_no=i + 2, agent_name="Sam") for i in range(5)]
        load_members(conn, "r1", rows, [], [stage(r) for r in rows])

    def test_clean_load_reconciles(self, conn):
        self.five_rows(conn)
        assert reconcile_staging(conn, "r1") == []

    def test_detects_agent_name_dropped_like_the_brief(self, conn):
        self.five_rows(conn)
        # The brief's staging table shows Agent_Name blank on 4 of 5 rows.
        conn.execute("UPDATE stg_member SET agent_name = NULL WHERE record_no > 2")
        assert reconcile_staging(conn, "r1") == [
            ReconciliationIssue("members_20240115.txt", "agent_name", "value lost", 4)
        ]

    def test_detects_changed_values(self, conn):
        self.five_rows(conn)
        conn.execute("UPDATE stg_member SET member_name = 'Elen' WHERE record_no = 2")
        assert reconcile_staging(conn, "r1") == [
            ReconciliationIssue("members_20240115.txt", "member_name", "value changed", 1)
        ]

    def test_detects_rows_missing_from_staging(self, conn):
        self.five_rows(conn)
        conn.execute("DELETE FROM stg_member WHERE record_no = 6")
        assert reconcile_staging(conn, "r1") == [
            ReconciliationIssue("members_20240115.txt", "*", "row missing", 1)
        ]

    def test_value_nulled_with_a_dq_error_is_explained(self, conn):
        row = raw("1", "USA", enrollment_date="2021-13-13")
        load_members(conn, "r1", [row], [], [stage(row)])
        assert reconcile_staging(conn, "r1") == []

    def test_null_tokens_and_trimming_are_not_changes(self, conn):
        row = raw("1", "USA", dob="NULL", tier_code=" gld ")
        load_members(conn, "r1", [row], [], [stage(row)])
        assert reconcile_staging(conn, "r1") == []


class TestSameDayDrops:
    """The file spec allows HHMMSSTT, i.e. several drops per day. "Latest record"
    means latest received (later file), not the one with the newest flight date."""

    MORNING = "members_20240116_090000.txt"
    EVENING = "members_20240116_180000.txt"

    def test_later_drop_wins_even_with_older_last_flight(self, conn):
        run(
            conn,
            "r1",
            raw("1", "IND", feed=date(2024, 1, 16), file=self.MORNING, last_flight_date="20240110"),
            raw("1", "USA", feed=date(2024, 1, 16), file=self.EVENING, last_flight_date="20240105"),
        )
        assert where_is(conn, "1") == [("USA",)]

    def test_earlier_drop_arriving_late_does_not_overwrite(self, conn):
        run(conn, "r1", raw("1", "USA", feed=date(2024, 1, 16), file=self.EVENING))
        stats = run(conn, "r2", raw("1", "IND", feed=date(2024, 1, 16), file=self.MORNING))
        assert stats.skipped_out_of_order == 1
        assert where_is(conn, "1") == [("USA",)]

    def test_rerunning_the_same_file_still_replaces(self, conn):
        run(conn, "r1", raw("1", "USA", feed=date(2024, 1, 16), file=self.EVENING, tier_code="GLD"))
        run(conn, "r2", raw("1", "USA", feed=date(2024, 1, 16), file=self.EVENING, tier_code="PLT"))
        assert conn.execute("SELECT tier_code FROM table_usa").fetchall() == [("PLT",)]


class TestRedemptionVersions:
    """txn_id is the key: a later feed updates a transaction, it does not add one."""

    def red(self, file, feed, status, miles=5000, errors=None):
        return Redemption(
            file,
            1,
            "223457",
            feed,
            "RX10092",
            date(2024, 1, 13),
            "SkyPoints",
            miles,
            status,
            errors=errors or [],
        )

    def current(self, conn):
        return conn.execute(
            "SELECT txn_id, status, miles_redeemed FROM v_member_redemption"
        ).fetchall()

    def test_pending_then_completed_counts_once(self, conn):
        run(conn, "r1", raw("223457", "USA"))
        load_redemptions(
            conn, "r1", [self.red("redemptions_20240115.json", date(2024, 1, 15), "PENDING")]
        )
        load_redemptions(
            conn, "r2", [self.red("redemptions_20240116.json", date(2024, 1, 16), "COMPLETED")]
        )
        assert self.current(conn) == [("RX10092", "COMPLETED", 5000)]

    def test_older_feed_arriving_late_does_not_revert_status(self, conn):
        run(conn, "r1", raw("223457", "USA"))
        load_redemptions(
            conn, "r1", [self.red("redemptions_20240116.json", date(2024, 1, 16), "COMPLETED")]
        )
        load_redemptions(
            conn, "r2", [self.red("redemptions_20240115.json", date(2024, 1, 15), "PENDING")]
        )
        assert self.current(conn) == [("RX10092", "COMPLETED", 5000)]

    def test_invalid_newer_version_does_not_erase_the_valid_one(self, conn):
        run(conn, "r1", raw("223457", "USA"))
        load_redemptions(
            conn, "r1", [self.red("redemptions_20240115.json", date(2024, 1, 15), "PENDING")]
        )
        load_redemptions(
            conn,
            "r2",
            [
                self.red(
                    "redemptions_20240116.json",
                    date(2024, 1, 16),
                    "COMPLETED",
                    miles=-1,
                    errors=["miles_redeemed: bad"],
                )
            ],
        )
        assert self.current(conn) == [("RX10092", "PENDING", 5000)]


class TestTargetLengthsAreEnforced:
    def test_over_long_value_cannot_reach_a_target_table(self, conn):
        # Mirrors Snowflake, where CHAR(1) rejects "Corp" and fails the statement.
        with pytest.raises(duckdb.ConstraintException):
            conn.execute(
                "INSERT INTO table_india (member_id, member_name, enrollment_date, country, "
                "member_type, source, source_file, record_no, feed_date, run_id) VALUES "
                "('1', 'Rahul', DATE '2022-03-05', 'IND', 'Corp', "
                "'s', 'f', 1, DATE '2024-01-15', 'r')"
            )

    def test_staging_rejects_it_first_so_routing_never_fails(self, conn):
        stats = run(conn, "r1", raw("1", "IND", member_type="Corp"), raw("2", "IND", record_no=3))
        assert stats.routed == {"table_india": 1}


class TestInvariants:
    """The routing invariants the README calls blocking, checked after every run."""

    def test_clean_routing_has_no_violations(self, conn):
        run(conn, "r1", raw("1", "IND"), raw("2", "USA", record_no=3))
        assert check_invariants(conn) == {}

    def test_detects_member_in_two_country_tables(self, conn):
        run(conn, "r1", raw("1", "IND"))
        conn.execute("INSERT INTO table_usa SELECT * REPLACE ('USA' AS country) FROM table_india")
        assert check_invariants(conn) == {
            "member in more than one country table": 1,
            "registry and country tables disagree": 1,
        }

    def test_detects_member_in_the_wrong_table(self, conn):
        run(conn, "r1", raw("1", "IND"))
        conn.execute("UPDATE table_india SET country = 'USA'")
        violations = check_invariants(conn)
        assert violations["member in the wrong country table"] == 1

    def test_detects_registry_drift(self, conn):
        run(conn, "r1", raw("1", "IND"))
        conn.execute("DELETE FROM member_registry")
        assert check_invariants(conn) == {"registry and country tables disagree": 1}
