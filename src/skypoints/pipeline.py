"""Orchestration: discover inputs, run every layer, return a report.

Input directory layout::

    <input>/members_YYYYMMDD.txt        member flat files (any number)
    <input>/redemptions_YYYYMMDD.json   redemption feeds (any number)
    <input>/extracts/AUS.xlsx|USA.csv|IND.csv   optional country extracts
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb

from skypoints.extracts import read_extract
from skypoints.flat_file import feed_date_from_name, read_flat_file
from skypoints.models import RawMember, RawReject
from skypoints.redemptions import read_redemptions
from skypoints.sources import EXTRACT_FILES, SOURCES
from skypoints.staging import stage
from skypoints.validation import (
    QualityReport,
    flag_duplicate_keys,
    flag_key_column_duplicates,
    summarize,
)
from skypoints.warehouse import (
    ReconciliationIssue,
    RoutingStats,
    create_schema,
    load_members,
    load_redemptions,
    reconcile_staging,
    route_members,
)


@dataclass
class RunReport:
    run_id: str
    files: list[str] = field(default_factory=list)
    raw_rejects: int = 0
    members: QualityReport = field(default_factory=QualityReport)
    reconciliation: list[ReconciliationIssue] = field(default_factory=list)
    routing: RoutingStats = field(default_factory=RoutingStats)
    redemptions_valid: int = 0
    redemptions_rejected: int = 0


def run(
    conn: duckdb.DuckDBPyConnection,
    input_dir: Path,
    as_of: date | None = None,
    extract_feed_date: date | None = None,
) -> RunReport:
    input_dir = Path(input_dir)
    report = RunReport(run_id=uuid.uuid4().hex[:12])
    create_schema(conn)

    raws: list[RawMember] = []
    rejects: list[RawReject] = []
    flat_files = sorted(input_dir.glob("members_*.txt"))
    for path in flat_files:
        result = read_flat_file(path)
        raws += result.records
        rejects += result.rejects
        report.files.append(path.name)

    extract_dir = input_dir / "extracts"
    extracts = sorted(p for p in extract_dir.glob("*") if p.stem.upper() in EXTRACT_FILES)
    if extracts:
        feed = extract_feed_date or _latest_feed_date(flat_files)
        for path in extracts:
            raws += read_extract(path, SOURCES[EXTRACT_FILES[path.stem.upper()]], feed)
            report.files.append(f"extracts/{path.name}")

    staged = [stage(r, as_of) for r in raws]
    flag_duplicate_keys(staged)
    flag_key_column_duplicates(staged)
    load_members(conn, report.run_id, raws, rejects, staged)
    report.raw_rejects = len(rejects)
    report.members = summarize(staged)
    report.reconciliation = reconcile_staging(conn, report.run_id)
    report.routing = route_members(conn, report.run_id)

    for path in sorted(input_dir.glob("redemptions_*.json")):
        result = read_redemptions(path)
        load_redemptions(conn, report.run_id, result.rows, result.rejects)
        report.files.append(path.name)
        report.redemptions_valid += sum(r.is_valid for r in result.rows)
        report.redemptions_rejected += sum(not r.is_valid for r in result.rows)
        report.raw_rejects += len(result.rejects)
    return report


def _latest_feed_date(flat_files: list[Path]) -> date:
    if not flat_files:
        raise ValueError(
            "extracts carry no feed date; pass extract_feed_date or include a members_ file"
        )
    return max(feed_date_from_name(p.name) for p in flat_files)


def format_report(report: RunReport) -> str:
    m, r = report.members, report.routing
    lines = [
        f"Run {report.run_id}",
        f"  files:       {', '.join(report.files) or '(none)'}",
        f"  members:     {m.total} staged, {m.valid} valid, {m.rejected} rejected",
        f"  raw rejects: {report.raw_rejects} (unparseable lines/documents)",
    ]
    for rule, count in m.error_counts.most_common():
        lines.append(f"    error   x{count}  {rule}")
    for rule, count in m.warning_counts.most_common():
        lines.append(f"    warning x{count}  {rule}")
    if report.reconciliation:
        lines.append("  reconciliation (raw vs staging): ISSUES")
        for issue in report.reconciliation:
            lines.append(
                f"    {issue.kind:<13} x{issue.rows}  {issue.column} in {issue.source_file}"
            )
    else:
        lines.append("  reconciliation (raw vs staging): OK, no values lost or changed")
    lines.append("  routing:")
    for table, count in sorted(r.routed.items()):
        lines.append(f"    {table:<18} {count}")
    lines.append(
        f"    moved {r.moved}, superseded in run {r.superseded_in_run}, "
        f"skipped out-of-order {r.skipped_out_of_order}"
    )
    lines.append(
        f"  redemptions: {report.redemptions_valid} valid, {report.redemptions_rejected} rejected"
    )
    return "\n".join(lines)
