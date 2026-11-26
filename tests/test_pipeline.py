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


class TestFileLevelQuarantine:
    """One bad file must not block the others in the same run."""

    def test_bad_file_name_is_quarantined(self, tmp_path):
        import shutil

        shutil.copy(SAMPLE / "members_20240115.txt", tmp_path)
        (tmp_path / "members_latest.txt").write_text("|H|Member_Name\n", encoding="utf-8")
        conn = duckdb.connect(":memory:")
        report = run(conn, tmp_path)
        assert report.members.total == 5
        assert [f for f, _ in report.files_rejected] == ["members_latest.txt"]
        assert (
            conn.execute(
                "SELECT count(*) FROM raw_reject WHERE source_file = 'members_latest.txt'"
            ).fetchone()[0]
            == 1
        )

    def test_header_missing_mandatory_column_is_quarantined(self, tmp_path):
        import shutil

        shutil.copy(SAMPLE / "members_20240115.txt", tmp_path)
        (tmp_path / "members_20240116.txt").write_text("|H|Member_Name\n|D|X\n", encoding="utf-8")
        report = run(duckdb.connect(":memory:"), tmp_path)
        assert report.members.total == 5
        assert "Member_Id" in report.files_rejected[0][1]
        assert "files rejected: 1" in format_report(report)


def test_routing_invariants_hold_after_the_sample_run(loaded):
    _, report = loaded
    assert report.invariant_violations == {}
    assert "invariants: OK" in format_report(report)


class TestCli:
    def test_query_prints_results(self, tmp_path, capsys):
        db = tmp_path / "w.duckdb"
        main(["run", str(SAMPLE), "--db", str(db)])
        capsys.readouterr()
        assert main(["query", "select member_name from table_canada", "--db", str(db)]) == 0
        assert "Nora" in capsys.readouterr().out

    def test_query_on_missing_warehouse_is_a_clear_error(self, tmp_path, capsys):
        with pytest.raises(SystemExit):
            main(["query", "select 1", "--db", str(tmp_path / "missing.duckdb")])
        assert "run `skypoints run` first" in capsys.readouterr().err

    def test_as_of_changes_age_and_stale(self, tmp_path, capsys):
        db = tmp_path / "w.duckdb"
        main(["run", str(SAMPLE), "--db", str(db), "--as-of", "2030-03-05"])
        with duckdb.connect(str(db)) as conn:
            assert conn.execute(
                "SELECT age FROM table_usa WHERE member_id = '223457'"
            ).fetchone() == (45,)


def test_query_output_survives_a_cp1252_console(tmp_path, monkeypatch):
    # Windows pipes/redirects encode stdout as cp1252; box-drawing characters crash it.
    import io
    import sys

    db = tmp_path / "w.duckdb"
    main(["run", str(SAMPLE), "--db", str(db)])
    buffer = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(buffer, encoding="cp1252"))
    assert main(["query", "select member_id, member_name from table_canada", "--db", str(db)]) == 0
    sys.stdout.flush()
    text = buffer.getvalue().decode("cp1252")
    assert "member_id" in text and "Nora" in text and "22345" in text


class TestPartialArrivals:
    """The two feeds arrive independently; a run may have only one, or nothing."""

    def test_run_with_only_the_redemption_feed(self, tmp_path):
        import shutil

        shutil.copy(SAMPLE / "redemptions_20240115.json", tmp_path)
        report = run(duckdb.connect(":memory:"), tmp_path)
        assert report.members.total == 0
        assert report.redemptions_valid == 2

    def test_run_with_an_empty_directory(self, tmp_path):
        report = run(duckdb.connect(":memory:"), tmp_path)
        assert (report.members.total, report.redemptions_valid) == (0, 0)
        assert report.invariant_violations == {}


def test_extracts_without_a_readable_members_file_are_quarantined_not_fatal(tmp_path):
    import shutil

    shutil.copytree(SAMPLE / "extracts", tmp_path / "extracts")
    shutil.copy(SAMPLE / "redemptions_20240115.json", tmp_path)
    (tmp_path / "members_20240115.txt").write_text("|H|Member_Name\n", encoding="utf-8")
    report = run(duckdb.connect(":memory:"), tmp_path)
    assert report.redemptions_valid == 2
    rejected = dict(report.files_rejected)
    assert set(rejected) == {"members_20240115.txt", "AUS.xlsx", "IND.csv", "USA.csv"}
    assert "no feed date" in rejected["USA.csv"]


class TestQueryErrors:
    def test_sql_error_is_a_clean_message(self, tmp_path, capsys):
        db = tmp_path / "w.duckdb"
        main(["run", str(SAMPLE), "--db", str(db)])
        capsys.readouterr()
        assert main(["query", "selct 1", "--db", str(db)]) == 1
        captured = capsys.readouterr()
        assert "Traceback" not in captured.err and "error" in captured.err.lower()

    def test_non_select_statement_does_not_crash(self, tmp_path, capsys):
        db = tmp_path / "w.duckdb"
        main(["run", str(SAMPLE), "--db", str(db)])
        capsys.readouterr()
        assert main(["query", "SET threads = 1", "--db", str(db)]) == 0
        assert "Success" in capsys.readouterr().out  # DuckDB reports a status row


def test_raw_reject_count_is_lines_only_files_listed_separately(tmp_path):
    import shutil

    shutil.copy(SAMPLE / "members_20240115.txt", tmp_path)
    (tmp_path / "members_latest.txt").write_text("|H|x\n", encoding="utf-8")
    report = run(duckdb.connect(":memory:"), tmp_path)
    assert report.raw_rejects == 0
    assert len(report.files_rejected) == 1


class TestCorruptResend:
    """A re-sent file that cannot be read must not erase what its earlier copy loaded."""

    def setup_dir(self, tmp_path):
        import shutil

        shutil.copy(SAMPLE / "members_20240115.txt", tmp_path)
        shutil.copy(SAMPLE / "redemptions_20240115.json", tmp_path)
        conn = duckdb.connect(":memory:")
        run(conn, tmp_path)
        return conn

    def test_corrupt_redemption_resend_keeps_the_loaded_transactions(self, tmp_path):
        conn = self.setup_dir(tmp_path)
        (tmp_path / "redemptions_20240115.json").write_bytes(b"\xff\xfe corrupt")
        report = run(conn, tmp_path)
        assert [f for f, _ in report.files_rejected] == ["redemptions_20240115.json"]
        assert count(conn, "v_member_redemption") == 2

    def test_corrupt_members_resend_keeps_landing_and_staging_lineage(self, tmp_path):
        conn = self.setup_dir(tmp_path)
        (tmp_path / "members_20240115.txt").write_text("|H|Member_Name\n", encoding="utf-8")
        run(conn, tmp_path)
        assert count(conn, "raw_member") == 5
        assert count(conn, "stg_member") == 5
        assert count(conn, "v_member_current") == 5


def test_format_table_renders_control_characters_on_one_line():
    from skypoints.cli import format_table

    text = format_table(["name"], [("Sam\neer",), ("tab\there",)])
    assert text.splitlines()[2:4] == [r"Sam\neer", r"tab\there"]  # shown, not printed
    assert len(text.splitlines()) == 5  # header, rule, 2 rows, count
