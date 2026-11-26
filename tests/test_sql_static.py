"""Static checks on sql/snowflake, since no Snowflake account runs it in CI.

1. Every file parses with sqlglot's Snowflake dialect, including the COPY INTO
   statements inside CREATE PIPE (which sqlglot otherwise passes through raw).
2. Every column reference in every DML statement and view resolves against the
   tables the DDL defines (sqlglot qualify with column validation).
3. The INSERT ALL in 04 lines up with the 20-column target template.
4. The record-level rule set in 02_staging.sql matches staging.py.

This cannot prove the SQL runs on Snowflake, but it catches typos, missing
columns and drift between the two implementations.
"""

import re
from pathlib import Path

import pytest

sqlglot = pytest.importorskip("sqlglot")
from sqlglot import exp  # noqa: E402
from sqlglot.optimizer.qualify import qualify  # noqa: E402

from skypoints import staging  # noqa: E402
from skypoints.sources import DATE_FIELDS  # noqa: E402

SQL_DIR = Path(__file__).parents[1] / "sql" / "snowflake"
TEXTS = {p.name: p.read_text(encoding="utf-8") for p in sorted(SQL_DIR.glob("*.sql"))}

# sqlglot cannot know these; both are verified against Snowflake documentation.
KNOWN_UNRESOLVABLE = {
    "v_copy_errors": "COPY_HISTORY table function columns",
    "v_unexpected_files": "DIRECTORY() table function columns",
    "ref_country": "VALUES columns are named COLUMN1..n in Snowflake",
}


def statements():
    for name, text in TEXTS.items():
        for stmt in sqlglot.parse(text, read="snowflake"):
            if stmt is not None:
                yield name, stmt


def build_schema():
    schema: dict = {"skypoints": {}}
    current = None

    def put(table: exp.Table, cols: dict) -> None:
        parts = [p.name.lower() for p in table.parts]
        db, name = (parts[-2], parts[-1]) if len(parts) >= 2 else (current, parts[-1])
        schema["skypoints"].setdefault(db, {})[name] = cols

    for _, stmt in statements():
        if isinstance(stmt, exp.Use):
            current = stmt.this.name.lower()
        elif isinstance(stmt, exp.Create) and stmt.kind == "TABLE" and not stmt.expression:
            if isinstance(stmt.this, exp.Schema):
                cols = {
                    c.name.lower(): c.args["kind"].sql() if c.args.get("kind") else "VARCHAR"
                    for c in stmt.this.expressions
                    if isinstance(c, exp.ColumnDef)
                }
                put(stmt.this.this, cols)
            else:
                source = stmt.find(exp.LikeProperty).this.name.lower()
                put(stmt.this, dict(schema["skypoints"][current][source]))
    # v_copy_errors reads the COPY_HISTORY table function (columns per Snowflake docs).
    schema["skypoints"]["landing"]["v_copy_errors"] = dict.fromkeys(
        [
            "target_table",
            "file_name",
            "first_error_message",
            "first_error_line_number",
            "error_count",
            "last_load_time",
        ],
        "VARCHAR",
    )
    # v_unexpected_files reads the DIRECTORY() table function of the stage.
    schema["skypoints"]["landing"]["v_unexpected_files"] = dict.fromkeys(
        ["relative_path", "size", "last_modified"], "VARCHAR"
    )
    stream = dict(schema["skypoints"]["landing"]["raw_member"])
    stream.update(
        dict.fromkeys(["metadata$action", "metadata$isupdate", "metadata$row_id"], "VARCHAR")
    )
    schema["skypoints"]["landing"]["raw_member_new"] = stream
    return schema


def test_every_file_parses():
    for text in TEXTS.values():
        sqlglot.parse(text, read="snowflake", error_level=sqlglot.ErrorLevel.RAISE)


def test_copy_into_inside_pipes_parses():
    bodies = re.findall(r"AUTO_INGEST = TRUE AS\s*(COPY INTO.*?;)", TEXTS["01_landing.sql"], re.S)
    assert len(bodies) == 2
    for body in bodies:
        sqlglot.parse_one(re.sub(r"--[^\n]*", "", body), read="snowflake")


def test_every_column_reference_resolves():
    schema = build_schema()
    current, failures, checked = None, [], 0
    for name, stmt in statements():
        if isinstance(stmt, exp.Use):
            current = stmt.this.name.lower()
            continue
        is_ctas = (
            isinstance(stmt, exp.Create)
            and stmt.kind in ("TABLE", "VIEW")  # not FUNCTION: its body is not a query
            and stmt.expression is not None
        )
        is_view = isinstance(stmt, exp.Create) and stmt.kind == "VIEW"
        if not (is_ctas or isinstance(stmt, (exp.Insert, exp.Merge, exp.Delete, exp.Update))):
            continue
        label = stmt.this.name if isinstance(stmt, exp.Create) else stmt.this.name
        target = stmt.find(exp.Table).name.lower()
        if target in KNOWN_UNRESOLVABLE or label.lower() in KNOWN_UNRESOLVABLE:
            continue
        checked += 1
        try:
            qualify(
                stmt.copy(),
                schema=schema,
                dialect="snowflake",
                catalog="skypoints",
                db=current,
                validate_qualify_columns=True,
            )
        except Exception as exc:  # noqa: BLE001 - report every failure at once
            failures.append(f"{name}: {label}: {str(exc).splitlines()[0]}")
        if is_ctas or is_view:  # later statements read from these
            q = qualify(
                stmt.expression.copy(),
                schema=schema,
                dialect="snowflake",
                catalog="skypoints",
                db=current,
            )
            table = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
            parts = [p.name.lower() for p in table.parts]
            db = parts[-2] if len(parts) >= 2 else current
            schema["skypoints"].setdefault(db, {})[parts[-1]] = {
                c.alias_or_name.lower(): "VARCHAR" for c in q.selects
            }
    assert failures == []
    assert checked >= 15


def test_insert_all_matches_target_template():
    insert = sqlglot.parse_one(
        re.search(r"(INSERT ALL.*?FROM incoming;)", TEXTS["04_route_members.sql"], re.S).group(1),
        read="snowflake",
    )
    template = sqlglot.parse_one(
        re.search(
            r"(CREATE TABLE IF NOT EXISTS member_country_template.*?\);)",
            TEXTS["03_targets.sql"],
            re.S,
        ).group(1),
        read="snowflake",
    )
    columns = [c.name for c in template.this.expressions if isinstance(c, exp.ColumnDef)]
    selected = insert.find(exp.Select).expressions
    assert len(selected) == len(columns)
    assert [e.alias_or_name for e in selected[:-1]] == columns[:-1]  # last is updated_at


def _rule(message: str) -> str:
    return message.split(":", 1)[0].strip()


def test_record_rules_match_python():
    sql = TEXTS["02_staging.sql"]
    errs, rest = sql.split(") AS errs", 1)
    errs = errs.rsplit("ARRAY_CONSTRUCT_COMPACT(", 1)[1]
    warns = rest.split(") AS warns", 1)[0]
    literal = r"'([^']*[a-z][^']*)', NULL\)"
    sql_errors = {_rule(s) for s in re.findall(literal, errs)}
    sql_warnings = {_rule(s) for s in re.findall(literal, warns)}

    src = Path(staging.__file__).read_text(encoding="utf-8")
    py_errors = {f"{n} is mandatory" for n in staging.MANDATORY}
    py_errors |= {f"{n} exceeds {limit} characters" for n, limit in staging.MAX_LENGTH.items()}
    py_errors |= set(DATE_FIELDS)
    py_errors |= {f"{n} is after the feed date" for n in DATE_FIELDS}
    py_errors |= {f"{n} is before 1900" for n in DATE_FIELDS}
    py_errors |= {_rule(m) for m in re.findall(r'errors\.append\(\s*f?"([^"{]+?)(?::|")', src)}
    py_warnings = {
        _rule(m) for m in re.findall(r'warnings\.append\(\s*(?:\n\s*)?f?"([^"{]+?)(?::|")', src)
    }
    py_warnings.add("member_id shorter than 6 digits, possibly truncated")  # templated

    # Same rule, enforced elsewhere: Python checks the file name and the field
    # count in the reader; in SQL an over-long country already fails the lookup.
    enforced_elsewhere_in_python = {
        "feed_date",
        "line has more fields than the header",
        "header does not match the layout (columns renamed, reordered or duplicated)",
    }
    enforced_elsewhere_in_sql = {"country exceeds 5 characters"}
    assert sql_errors - py_errors == enforced_elsewhere_in_python
    assert py_errors - sql_errors == enforced_elsewhere_in_sql
    # Python-only: Snowflake has no --as-of; its age is always against the feed
    # date, where a DOB after the feed date is already an error.
    python_only_warnings = {"as-of date is before the date of birth"}
    assert py_warnings - sql_warnings == python_only_warnings
    assert sql_warnings - py_warnings == set()


def test_null_tokens_split_like_python():
    """NULL_IF (all columns, names included) holds only the name-safe tokens; the
    other tokens are nulled per column in 02_staging, as staging._clean does."""
    from skypoints.dates import NULL_TOKENS
    from skypoints.staging import FREE_TEXT_NULL_TOKENS

    null_if = re.search(r"NULL_IF = \((.*?)\)", TEXTS["01_landing.sql"], re.S).group(1)
    listed = set(re.findall(r"'([^']*)'", null_if))
    expected = {v for t in FREE_TEXT_NULL_TOKENS for v in (t, t.lower(), t.capitalize())}
    assert listed == expected

    tok = TEXTS["02_staging.sql"].split("WITH tok AS (", 1)[1].split("hdr AS (", 1)[0]
    coded_tokens = set(re.findall(r"IN \(([^)]*)\)", tok))
    assert len(coded_tokens) == 1  # every column uses the same list
    in_sql = set(re.findall(r"'([^']*)'", coded_tokens.pop()))
    assert in_sql == {t for t in NULL_TOKENS if t not in FREE_TEXT_NULL_TOKENS}
    for field in ("member_name", "agent_name"):
        assert f"r.{field})" not in tok  # names are never token-nulled


def test_redemption_merge_never_inserts_a_null_member_id():
    merge = TEXTS["05_redemptions.sql"].split("MERGE INTO redemption", 1)[1]
    assert "NULLIF(TRIM(scalar_text(r.payload:member_id)), '') IS NOT NULL" in merge
    assert "'feed_date is mandatory'" in merge


def test_header_check_is_one_row_per_file():
    hdr = TEXTS["02_staging.sql"].split("hdr AS (", 1)[1].split("src AS (", 1)[0]
    assert "GROUP BY source_file" in hdr  # a duplicated header must not multiply rows
    assert "COUNT(*) = 1" in hdr


def test_json_values_are_cast_only_when_scalar():
    # VARIANT::VARCHAR on an object/array raises and would fail the whole MERGE.
    for name in ("05_redemptions.sql", "06_validations.sql"):
        code = re.sub(r"--[^\n]*", "", TEXTS[name])
        raw_casts = re.findall(r"(?:f\.value|payload|txn):\w+::(?:VARCHAR|NUMBER)", code)
        assert raw_casts == [], (name, raw_casts)


def test_sql_duplicate_member_id_warning_ignores_rejected_rows():
    update = TEXTS["02_staging.sql"].split("UPDATE stg_member s", 1)[1]
    assert update.count("is_valid") >= 2


def test_copy_errors_cover_both_landing_tables():
    view = TEXTS["01_landing.sql"].split("CREATE OR REPLACE VIEW v_copy_errors", 1)[1]
    assert "'RAW_MEMBER'" in view and "'RAW_REDEMPTION'" in view
    assert "v_copy_errors" in TEXTS["06_validations.sql"]


def test_member_id_filter_matches_python_types():
    merge = TEXTS["05_redemptions.sql"].split("MERGE INTO redemption", 1)[1]
    assert "IS_VARCHAR(r.payload:member_id) OR IS_INTEGER(r.payload:member_id)" in merge


def test_insert_all_has_an_else_branch_so_no_member_disappears():
    insert = re.search(r"INSERT ALL.*?FROM incoming;", TEXTS["04_route_members.sql"], re.S).group(0)
    assert "ELSE INTO member_unroutable" in insert
    assert "member_unroutable" in TEXTS["03_targets.sql"]
    assert "member_unroutable" in TEXTS["06_validations.sql"]


def test_regex_dots_are_escaped_for_snowflake_string_literals():
    # In a Snowflake string literal '\.' collapses to '.', which a regex reads as
    # "any character"; a literal dot needs '\\.' in the SQL text.
    for name, text in TEXTS.items():
        code = re.sub(r"--[^\n]*", "", text)
        assert re.findall(r"(?<!\\)\\\.", code) == [], name


def test_files_off_the_naming_spec_are_reported():
    assert "DIRECTORY = (ENABLE = TRUE" in TEXTS["01_landing.sql"]
    assert "v_unexpected_files" in TEXTS["01_landing.sql"]
    assert "v_unexpected_files" in TEXTS["06_validations.sql"]
