"""Command line entry point.

skypoints run data/sample --db out/skypoints.duckdb
skypoints query "select * from v_member_current" --db out/skypoints.duckdb
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

import duckdb

from skypoints.pipeline import format_report, run

# Control characters shown visibly so each row stays on one line.
_VISIBLE = str.maketrans({"\r": "\\r", "\n": "\\n", "\t": "\\t"})


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="skypoints", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    run_cmd = sub.add_parser("run", help="load an input directory into the warehouse")
    run_cmd.add_argument("input_dir", type=Path)
    run_cmd.add_argument("--db", type=Path, default=Path("out/skypoints.duckdb"))
    run_cmd.add_argument(
        "--as-of",
        type=date.fromisoformat,
        help="date for Age/Stale_Member (default: each record's feed date)",
    )
    run_cmd.add_argument(
        "--extract-feed-date",
        type=date.fromisoformat,
        help="feed date for country extracts (default: latest members_ file date)",
    )

    query_cmd = sub.add_parser(
        "query", help="run a SQL query against the warehouse (no DuckDB CLI needed)"
    )
    query_cmd.add_argument("sql")
    query_cmd.add_argument("--db", type=Path, default=Path("out/skypoints.duckdb"))

    args = parser.parse_args(argv)
    if args.command == "query":
        if not args.db.exists():
            parser.error(f"warehouse {args.db} does not exist; run `skypoints run` first")
        with duckdb.connect(str(args.db), read_only=True) as conn:
            try:
                result = conn.execute(args.sql)
            except duckdb.Error as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
            if result.description is None:  # statement with no result set
                print("OK")
                return 0
            columns = [d[0] for d in result.description]
            print(format_table(columns, result.fetchall()))
        return 0

    args.db.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(args.db)) as conn:
        report = run(conn, args.input_dir, args.as_of, args.extract_feed_date)
    print(format_report(report))
    print(f"\nWarehouse: {args.db}")
    return 0


def format_table(columns: list[str], rows: list[tuple]) -> str:
    """Plain-ASCII table. DuckDB's own rendering uses box-drawing characters,
    which crash on a Windows console or pipe that encodes stdout as cp1252."""
    cells = [["NULL" if v is None else str(v).translate(_VISIBLE) for v in row] for row in rows]
    widths = [max([len(c), *(len(r[i]) for r in cells)]) for i, c in enumerate(columns)]

    def line(values: list[str]) -> str:
        return " | ".join(v.ljust(w) for v, w in zip(values, widths, strict=True)).rstrip()

    rule = "-+-".join("-" * w for w in widths)
    body = [line(r) for r in cells]
    return "\n".join(
        [line(columns), rule, *body, f"({len(rows)} row{'s' if len(rows) != 1 else ''})"]
    )


if __name__ == "__main__":
    raise SystemExit(main())
