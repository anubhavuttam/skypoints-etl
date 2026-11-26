"""Set-level data quality checks and the run summary.

Key columns: the layout marks *Member Name* as the key column, so its uniqueness is
checked and reported, as deliverable 5 asks. It is not used as the routing key,
though: names repeat (the AUS and USA samples both have a "Mike") and the redemption
feed identifies members by ``member_id``, so ``member_id`` is the business key that
latest-record-wins and the target primary keys use. See the README.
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
        if row.is_valid and row.member_id is not None:
            groups[(row.source_file, row.member_id)].append(row)
    for (_, member_id), dupes in groups.items():
        if len(dupes) > 1:
            lines = ", ".join(str(d.record_no) for d in dupes)
            for d in dupes:
                d.warnings.append(f"duplicate member_id in file: {member_id!r} (records {lines})")


def flag_key_column_duplicates(rows: list[StagedMember]) -> None:
    """Report the layout's key column (Member Name) when it is not unique.

    A name shared by different member_ids breaks the layout's key assumption, so
    anything downstream keyed on name would merge two people. Compared trimmed and
    case-insensitively across the valid rows of the run. Across runs, the
    Snowflake check in 06_validations compares all current members.
    """
    ids_by_name: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        if row.is_valid and row.member_name and row.member_id:
            ids_by_name[row.member_name.strip().casefold()].add(row.member_id)
    for row in rows:
        if not row.is_valid or not row.member_name:
            continue
        ids = ids_by_name.get(row.member_name.strip().casefold(), set())
        if len(ids) > 1:
            row.warnings.append(
                f"key column member_name not unique: {row.member_name!r} "
                f"used by member_ids {sorted(ids)}"
            )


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
