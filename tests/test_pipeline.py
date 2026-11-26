"""End-to-end run over the real sample data shipped with the assessment."""

from pathlib import Path

import duckdb
import pytest

from skypoints.cli import main
from skypoints.pipeline import format_report, run

SAMPLE = Path(__file__).parents[1] / "data" / "sample"


@pytest.fixture(scope="module")
def loaded():
    conn = duckdb.connect(":memory:")
    report = run(conn, SAMPLE)
    yield conn, report
    conn.close()


def count(conn, table):
    return conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_reads_every_sample_input(loaded):
    _, report = loaded
    assert report.files == [
        "members_20240115.txt",
        "extracts/AUS.xlsx",
        "extracts/IND.csv",
        "extracts/USA.csv",
        "redemptions_20240115.json",
    ]


def test_member_counts(loaded):
    _, report = loaded
    # 5 flat-file + 3 AUS + 3 IND + 3 USA; only Jonnathan (2021-13-13) is rejected.
    assert report.members.total == 14
    assert report.members.rejected == 1
    assert report.members.error_counts == {"enrollment_date": 1}


def test_country_tables(loaded):
    conn, _ = loaded
    assert count(conn, "table_usa") == 4  # Elena + Sam, John, Mike
    assert count(conn, "table_india") == 4  # Ravi + Vikas, Rahul, Sameer
    assert count(conn, "table_australia") == 3  # Jacob (AU) + Mike, Cristina
    assert count(conn, "table_canada") == 1
    assert count(conn, "table_philippines") == 1


def test_rejected_row_is_kept_with_reason(loaded):
    conn, _ = loaded
    name, errors = conn.execute(
        "SELECT member_name, dq_errors FROM stg_member WHERE NOT is_valid"
    ).fetchone()
    assert name == "Jonnathan"
    assert "2021-13-13" in errors[0]


def test_sample_data_issues_are_reported_as_warnings(loaded):
    _, report = loaded
    warnings = report.members.warning_counts
    assert warnings["country code normalized"] == 2  # AU -> AUS, PHIL -> PHL
    assert warnings["member_id shorter than 6 digits, possibly truncated"] == 2
    assert warnings["key column member_name not unique"] == 2  # Mike in AUS and USA


def test_redemptions_join_to_elena(loaded):
    conn, report = loaded
    assert report.redemptions_valid == 2
    rows = conn.execute(
        "SELECT txn_id, member_name, country FROM v_member_redemption ORDER BY txn_id"
    ).fetchall()
    assert rows == [("RX10091", "Elena", "USA"), ("RX10092", "Elena", "USA")]


def test_report_renders(loaded):
    _, report = loaded
    text = format_report(report)
    assert "14 staged, 13 valid, 1 rejected" in text
    assert "table_usa" in text


def test_cli_runs_end_to_end(tmp_path, capsys):
    db = tmp_path / "w.duckdb"
    assert main(["run", str(SAMPLE), "--db", str(db)]) == 0
    assert "13 valid" in capsys.readouterr().out
    with duckdb.connect(str(db)) as conn:
        assert count(conn, "v_member_current") == 13


def test_staging_reconciles_with_landing(loaded):
    _, report = loaded
    assert report.reconciliation == []
    assert "reconciliation (raw vs staging): OK" in format_report(report)


def test_next_day_feed_moves_ravi_from_india_to_usa():
    conn = duckdb.connect(":memory:")
    run(conn, SAMPLE)
    report = run(conn, SAMPLE.parent / "demo")
    assert report.routing.moved == 1
    assert conn.execute(
        "SELECT country, tier_code FROM v_member_current WHERE member_id = '223458'"
    ).fetchall() == [("USA", "GLD")]
    assert count(conn, "table_india") == 3  # Vikas, Rahul, Sameer remain
    conn.close()
