"""Set-level data quality checks and the run summary.

Key column: the layout marks *Member Name* as the key, but names are not unique
(the AUS and USA samples both have a "Mike"). ``member_id`` is used as the business
key instead. See the README.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field

from skypoints.models import StagedMember


def flag_duplicate_keys(rows: list[StagedMember]) -> None:
    """Warn on a member_id repeated within one source file.

    Across files a repeat is an update, which latest-record-wins handles. Within one
    file it is ambiguous; the later line wins, and the duplicate is reported.
    """
    groups: dict[tuple[str, str], list[StagedMember]] = defaultdict(list)
    for row in rows:
        if row.member_id is not None:
            groups[(row.source_file, row.member_id)].append(row)
    for (_, member_id), dupes in groups.items():
        if len(dupes) > 1:
            lines = ", ".join(str(d.record_no) for d in dupes)
            for d in dupes:
                d.warnings.append(f"duplicate member_id {member_id!r} in file (records {lines})")


@dataclass
class QualityReport:
    total: int = 0
    valid: int = 0
    rejected: int = 0
    error_counts: Counter[str] = field(default_factory=Counter)
    warning_counts: Counter[str] = field(default_factory=Counter)


def summarize(rows: Iterable[StagedMember]) -> QualityReport:
    report = QualityReport()
    for row in rows:
        report.total += 1
        if row.is_valid:
            report.valid += 1
        else:
            report.rejected += 1
        report.error_counts.update(_rule(e) for e in row.errors)
        report.warning_counts.update(_rule(w) for w in row.warnings)
    return report


def _rule(message: str) -> str:
    """Group messages by rule, dropping the offending value after the colon."""
    return message.split(":", 1)[0]
