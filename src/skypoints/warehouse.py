"""Local warehouse on DuckDB: landing -> staging -> per-country targets.

This mirrors ``sql/snowflake`` so the full pipeline can be run and tested on a
laptop. The routing SQL is the same shape as the Snowflake version (QUALIFY +
delete/insert driven by a member registry).

Routing rules
-------------
* Only rows that passed staging validation are routed.
* "Latest" means latest *received*: newest feed_date, then the later file (file
  names are fixed-width <name>_<YYYYMMDD>[_<HHMMSS[TT]>], so name order is time
  order for same-day drops), then the later line. Last_Flight_Date is a business
  attribute, not a version marker, so a correction with an older flight date
  still wins.
* Against what is already loaded, an incoming record wins if its (feed_date,
  source_file) is the same or newer than the registered one. An older file
  arriving late, including an earlier drop from the same day, does not overwrite
  newer data; it is counted as ``skipped_out_of_order``. The same file re-run
  replaces its own rows.
* A member who moved country is deleted from the old country table and inserted
  into the new one, in one transaction, so they are never in two tables.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field

import duckdb

from skypoints.countries import COUNTRIES, target_table_for
from skypoints.dates import NULL_TOKENS
from skypoints.models import MEMBER_FIELDS, RawMember, RawReject, StagedMember
from skypoints.redemptions import Redemption

# (name, target type, NOT NULL in target). Staging uses the same columns but
# unconstrained, because it must hold the invalid rows too.
_MEMBER_COLUMNS: tuple[tuple[str, str, bool], ...] = (
    ("member_id", "VARCHAR(18)", True),
    ("member_name", "VARCHAR(255)", True),
    ("enrollment_date", "DATE", True),
    ("last_flight_date", "DATE", False),
    ("tier_code", "VARCHAR(5)", False),
    ("agent_name", "VARCHAR(255)", False),
    ("state", "VARCHAR(5)", False),
    ("country", "VARCHAR(5)", True),
    ("post_code", "VARCHAR(5)", False),
    ("dob", "DATE", False),
    ("is_active", "VARCHAR(1)", False),
    ("member_type", "VARCHAR(1)", False),
    ("age", "INTEGER", False),
    ("stale_member", "BOOLEAN", False),
    ("source", "VARCHAR", True),
    ("source_file", "VARCHAR", True),
    ("record_no", "INTEGER", True),
    ("feed_date", "DATE", True),
    ("run_id", "VARCHAR", True),
)


def _target_column(name: str, typ: str, required: bool) -> str:
    ddl = f"{name} {typ}"
    if required:
        ddl += " NOT NULL"
    if name == "member_id":
        ddl += " PRIMARY KEY"
    if "(" in typ:
        # DuckDB ignores VARCHAR(n) lengths; Snowflake enforces them and fails the
        # whole statement on one over-long value. The CHECK makes the reference
        # implementation fail the same way, so tests catch a missing length rule.
        limit = typ[typ.index("(") + 1 : -1]
        ddl += f" CHECK (length({name}) <= {limit})"
    return ddl


_TARGET_COLUMNS = ",\n".join(_target_column(*column) for column in _MEMBER_COLUMNS)
_STAGING_COLUMNS = ",\n".join(f"{name} {typ.split('(')[0]}" for name, typ, _ in _MEMBER_COLUMNS)
_TARGET_SELECT = ", ".join(name for name, _, _ in _MEMBER_COLUMNS)


def create_schema(conn: duckdb.DuckDBPyConnection) -> None:
    raw_cols = ",\n".join(f"{name} VARCHAR" for name in MEMBER_FIELDS)
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS raw_member (
            run_id VARCHAR NOT NULL, source VARCHAR NOT NULL, source_file VARCHAR NOT NULL,
            record_no INTEGER NOT NULL, feed_date DATE NOT NULL,
            {raw_cols},
            loaded_at TIMESTAMP DEFAULT current_timestamp
        )""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS raw_reject (
            run_id VARCHAR NOT NULL, source VARCHAR NOT NULL, source_file VARCHAR NOT NULL,
            record_no INTEGER NOT NULL, raw_line VARCHAR, reason VARCHAR NOT NULL,
            loaded_at TIMESTAMP DEFAULT current_timestamp
        )""")
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS stg_member (
            {_STAGING_COLUMNS},
            is_valid BOOLEAN NOT NULL,
            dq_errors VARCHAR[],
            dq_warnings VARCHAR[]
        )""")
    for iso3 in COUNTRIES:
        conn.execute(f"CREATE TABLE IF NOT EXISTS {target_table_for(iso3)} ({_TARGET_COLUMNS})")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS member_registry (
            member_id VARCHAR(18) PRIMARY KEY, country VARCHAR(5) NOT NULL,
            feed_date DATE NOT NULL, source_file VARCHAR NOT NULL, record_no INTEGER NOT NULL,
            run_id VARCHAR NOT NULL
        )""")
    conn.execute("""
        CREATE TABLE IF NOT EXISTS redemption (
            run_id VARCHAR NOT NULL, source_file VARCHAR NOT NULL, record_no INTEGER NOT NULL,
            member_id VARCHAR(18) NOT NULL, feed_date DATE, txn_id VARCHAR, txn_date DATE,
            partner VARCHAR, miles_redeemed BIGINT, status VARCHAR,
            is_valid BOOLEAN NOT NULL, dq_errors VARCHAR[]
        )""")
    union = "\nUNION ALL\n".join(
        f"SELECT {_TARGET_SELECT} FROM {target_table_for(c)}" for c in COUNTRIES
    )
    conn.execute(f"CREATE OR REPLACE VIEW v_member_current AS {union}")
    # `redemption` keeps every version received (one row per file). The current
    # state of a transaction is its latest VALID version: a later feed moves
    # PENDING -> COMPLETED without double counting, an older feed arriving late
    # cannot revert it, and a broken update cannot erase a good record. This is
    # what the guarded MERGE in sql/snowflake/05_redemptions.sql produces.
    conn.execute("""
        CREATE OR REPLACE VIEW v_redemption_current AS
        SELECT * FROM redemption
        WHERE is_valid
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY txn_id ORDER BY feed_date DESC, source_file DESC, record_no DESC
        ) = 1""")
    conn.execute("""
        CREATE OR REPLACE VIEW v_member_redemption AS
        SELECT r.txn_id, r.txn_date, r.partner, r.miles_redeemed, r.status,
               r.member_id, m.member_name, m.country, m.tier_code, m.stale_member,
               (m.member_id IS NULL) AS orphan_redemption
        FROM v_redemption_current r
        LEFT JOIN v_member_current m USING (member_id)""")


def load_members(
    conn: duckdb.DuckDBPyConnection,
    run_id: str,
    raws: Sequence[RawMember],
    rejects: Sequence[RawReject],
    staged: Sequence[StagedMember],
) -> None:
    """Land raw rows, rejects and staged rows. Re-loading a file replaces it."""
    files = _files_read(raws, rejects)
    with _transaction(conn):
        for table in ("raw_member", "raw_reject", "stg_member"):
            _delete_files(conn, table, files)
        if raws:
            cols = ", ".join(MEMBER_FIELDS)
            marks = ", ".join("?" * (5 + len(MEMBER_FIELDS)))
            conn.executemany(
                f"INSERT INTO raw_member (run_id, source, source_file, record_no, feed_date, "
                f"{cols}) VALUES ({marks})",
                [
                    [run_id, r.source, r.source_file, r.record_no, r.feed_date]
                    + [r.get(f) for f in MEMBER_FIELDS]
                    for r in raws
                ],
            )
        if rejects:
            conn.executemany(
                "INSERT INTO raw_reject (run_id, source, source_file, record_no, raw_line, reason)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                [
                    [run_id, r.source, r.source_file, r.record_no, r.raw_line, r.reason]
                    for r in rejects
                ],
            )
        if staged:
            conn.executemany(
                f"INSERT INTO stg_member ({_TARGET_SELECT}, is_valid, dq_errors, dq_warnings) "
                f"VALUES ({', '.join('?' * 22)})",
                [_staged_row(s, run_id) for s in staged],
            )


@dataclass
class RoutingStats:
    routed: dict[str, int] = field(default_factory=dict)  # target table -> rows written
    moved: int = 0
    skipped_out_of_order: int = 0
    superseded_in_run: int = 0


def route_members(conn: duckdb.DuckDBPyConnection, run_id: str) -> RoutingStats:
    stats = RoutingStats()
    with _transaction(conn):
        conn.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE batch_winner AS
            SELECT {_TARGET_SELECT}
            FROM stg_member
            WHERE run_id = ? AND is_valid
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY member_id
                ORDER BY feed_date DESC, source_file DESC, record_no DESC
            ) = 1""",
            [run_id],
        )
        valid_in_run = conn.execute(
            "SELECT count(*) FROM stg_member WHERE run_id = ? AND is_valid", [run_id]
        ).fetchone()[0]
        winners = conn.execute("SELECT count(*) FROM batch_winner").fetchone()[0]
        stats.superseded_in_run = valid_in_run - winners

        conn.execute("""
            CREATE OR REPLACE TEMP TABLE incoming AS
            SELECT w.*, r.country AS previous_country
            FROM batch_winner w
            LEFT JOIN member_registry r USING (member_id)
            WHERE r.member_id IS NULL
               OR w.feed_date > r.feed_date
               OR (w.feed_date = r.feed_date AND w.source_file >= r.source_file)""")
        stats.skipped_out_of_order = (
            winners - conn.execute("SELECT count(*) FROM incoming").fetchone()[0]
        )
        stats.moved = conn.execute(
            "SELECT count(*) FROM incoming "
            "WHERE previous_country IS NOT NULL AND previous_country <> country"
        ).fetchone()[0]

        # Never delete and re-insert the same key in one transaction: DuckDB before
        # 1.2 rejects that as a duplicate key ("over-eager constraint checking").
        # Remove a member only from tables that are not their country any more,
        # and upsert into the one that is. Same result, closer to the MERGE in
        # sql/snowflake.
        for iso3 in COUNTRIES:
            table = target_table_for(iso3)
            conn.execute(
                f"DELETE FROM {table} WHERE member_id IN "
                "(SELECT member_id FROM incoming WHERE country <> ?)",
                [iso3],
            )
            conn.execute(
                f"INSERT OR REPLACE INTO {table} "
                f"SELECT {_TARGET_SELECT} FROM incoming WHERE country = ?",
                [iso3],
            )
            written = conn.execute(
                "SELECT count(*) FROM incoming WHERE country = ?", [iso3]
            ).fetchone()[0]
            if written:
                stats.routed[table] = written

        conn.execute("""
            INSERT OR REPLACE INTO member_registry
            SELECT member_id, country, feed_date, source_file, record_no, run_id FROM incoming""")
    return stats


def load_redemptions(
    conn: duckdb.DuckDBPyConnection,
    run_id: str,
    rows: Iterable[Redemption],
    rejects: Sequence[RawReject] = (),
) -> None:
    rows = list(rows)
    files = _files_read(rows, rejects)
    with _transaction(conn):
        for table in ("redemption", "raw_reject"):
            _delete_files(conn, table, files)
        if rows:
            conn.executemany(
                "INSERT INTO redemption VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    [
                        run_id,
                        r.source_file,
                        r.record_no,
                        r.member_id,
                        r.feed_date,
                        r.txn_id,
                        r.txn_date,
                        r.partner,
                        r.miles_redeemed,
                        r.status,
                        r.is_valid,
                        r.errors,
                    ]
                    for r in rows
                ],
            )
        if rejects:
            conn.executemany(
                "INSERT INTO raw_reject (run_id, source, source_file, record_no, raw_line, reason)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                [
                    [run_id, r.source, r.source_file, r.record_no, r.raw_line, r.reason]
                    for r in rejects
                ],
            )


@dataclass(frozen=True)
class ReconciliationIssue:
    source_file: str
    column: str
    kind: str  # "row missing" | "value lost" | "value changed"
    rows: int


# Columns staging may only trim / upper-case. Country is excluded from the
# "changed" check because alias normalization (AU -> AUS) is intentional and is
# already reported as a warning.
_TEXT_COLUMNS = (
    "member_name",
    "member_id",
    "tier_code",
    "agent_name",
    "state",
    "post_code",
    "is_active",
    "member_type",
)
_ALL_COLUMNS = (*_TEXT_COLUMNS, "country", "enrollment_date", "last_flight_date", "dob")


def reconcile_staging(conn: duckdb.DuckDBPyConnection, run_id: str) -> list[ReconciliationIssue]:
    """Compare landing with staging, row by row and column by column.

    Catches the defects visible in the brief's own staging table: Agent_Name
    blanked on 4 of 5 rows ("value lost"), and DOB 03051985 turned into 3051985 by a
    numeric type ("value changed"; here it is impossible by construction because
    staging types it as DATE). A value may only disappear in staging if a DQ error
    for that column explains why.
    """
    null_tokens = ", ".join(f"'{t}'" for t in sorted(NULL_TOKENS))

    def present(col: str) -> str:
        return f"(r.{col} IS NOT NULL AND upper(trim(r.{col})) NOT IN ({null_tokens}))"

    parts = []
    for col in _ALL_COLUMNS:
        # Every DQ message starts with its column name; '|' delimits messages.
        # (String match rather than a list lambda: lambda syntax differs across
        # DuckDB versions.)
        explained = f"coalesce(contains('|' || array_to_string(s.dq_errors, '|'), '|{col}'), false)"
        parts.append(
            f"SELECT r.source_file, '{col}', 'value lost', "
            f"count(*) FILTER (WHERE {present(col)} AND s.{col} IS NULL AND NOT {explained}) "
            "FROM raw_member r JOIN stg_member s USING (source_file, record_no, run_id) "
            "WHERE r.run_id = $run GROUP BY ALL"
        )
    for col in _TEXT_COLUMNS:
        parts.append(
            f"SELECT r.source_file, '{col}', 'value changed', "
            f"count(*) FILTER (WHERE {present(col)} AND s.{col} IS NOT NULL "
            f"AND upper(trim(r.{col})) <> upper(s.{col})) "
            "FROM raw_member r JOIN stg_member s USING (source_file, record_no, run_id) "
            "WHERE r.run_id = $run GROUP BY ALL"
        )
    parts.append(
        "SELECT r.source_file, '*', 'row missing', count(*) "
        "FROM raw_member r ANTI JOIN stg_member s USING (source_file, record_no, run_id) "
        "WHERE r.run_id = $run GROUP BY ALL"
    )
    rows = conn.execute("\nUNION ALL\n".join(parts), {"run": run_id}).fetchall()
    return [
        ReconciliationIssue(file, column, kind, count)
        for file, column, kind, count in sorted(rows)
        if count
    ]


def check_invariants(conn: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Blocking checks on the target state; returns only the violated ones.

    Mirrors the 'blocking' rows of sql/snowflake/06_validations.sql. Routing is
    designed so these are always zero; a non-zero count means a bug or a manual
    edit, and the run should be treated as failed.
    """
    wrong_table = "\nUNION ALL\n".join(
        f"SELECT member_id FROM {target_table_for(c)} WHERE country <> '{c}'" for c in COUNTRIES
    )
    checks = {
        "member in more than one country table": (
            "SELECT count(*) FROM (SELECT member_id FROM v_member_current "
            "GROUP BY member_id HAVING count(*) > 1)"
        ),
        "member in the wrong country table": f"SELECT count(*) FROM ({wrong_table})",
        "registry and country tables disagree": (
            "SELECT count(*) FROM member_registry g "
            "FULL OUTER JOIN v_member_current m ON m.member_id = g.member_id "
            "AND m.country = g.country "
            "WHERE g.member_id IS NULL OR m.member_id IS NULL"
        ),
        "more than one current version of a txn_id": (
            "SELECT count(*) FROM (SELECT txn_id FROM v_redemption_current "
            "GROUP BY txn_id HAVING count(*) > 1)"
        ),
    }
    results = {name: conn.execute(sql).fetchone()[0] for name, sql in checks.items()}
    return {name: count for name, count in results.items() if count}


def _staged_row(s: StagedMember, run_id: str) -> list[object]:
    return [
        s.member_id,
        s.member_name,
        s.enrollment_date,
        s.last_flight_date,
        s.tier_code,
        s.agent_name,
        s.state,
        s.country,
        s.post_code,
        s.dob,
        s.is_active,
        s.member_type,
        s.age,
        s.stale_member,
        s.source,
        s.source_file,
        s.record_no,
        s.feed_date,
        run_id,
        s.is_valid,
        s.errors,
        s.warnings,
    ]


def _files_read(rows: Iterable, rejects: Sequence[RawReject]) -> list[str]:
    """Files whose earlier rows this load replaces: those actually read now.

    A file quarantined whole (reject with record_no 0) was not read, so its
    earlier good load must stay; only its reject is added."""
    read = {r.source_file for r in rows} | {r.source_file for r in rejects if r.record_no}
    return sorted(read)


def _delete_files(conn: duckdb.DuckDBPyConnection, table: str, files: list[str]) -> None:
    """Remove a file's earlier rows so a reload replaces them. No-op for no files:
    duckdb 2.x rejects executemany with an empty parameter list, and a run can
    legitimately have no files of a kind (e.g. only the redemption feed arrived)."""
    if files:
        conn.executemany(f"DELETE FROM {table} WHERE source_file = ?", [[f] for f in files])


class _transaction:
    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self.conn = conn

    def __enter__(self) -> None:
        self.conn.execute("BEGIN TRANSACTION")

    def __exit__(self, exc_type, exc, tb) -> None:
        self.conn.execute("ROLLBACK" if exc_type else "COMMIT")
