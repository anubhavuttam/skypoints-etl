"""Reader for the pipe-delimited member profile flat file.

Layout (from the design document)::

    |H|Member_Name|Member_Id|...      header record, exactly one, first
    |D|Elena|223457|...               detail records

File name: ``<name>_<YYYYMMDD>[_<HHMMSS[TT]>].<ext>``. The date is the feed
(business) date. The optional time (the brief's HHMMSSTT, TT = hundredths) allows
several drops per day; because the format is fixed-width, sorting file names sorts
them chronologically, which the routing tie-break relies on.

Malformed lines become ``RawReject`` entries rather than aborting the file: one bad
row in a billion-row feed should be quarantined, not block the load. A header that
is missing a mandatory column *does* fail the file, since every row would be unusable.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path

from skypoints.models import MEMBER_FIELDS, RawMember, RawReject
from skypoints.sources import FLAT_FILE, SourceSpec

MANDATORY_HEADER_COLUMNS = ("Member_Name", "Member_Id", "Enrollment_Date")
_FILE_NAME = re.compile(
    r"_(?P<date>\d{8})(?:_(?P<time>\d{6})(?P<hundredths>\d{2})?)?\.[A-Za-z0-9]+$"
)


class FileNameError(ValueError):
    """The file name does not follow the <name>_<YYYYMMDD>[_<HHMMSS[TT]>].<ext> spec."""


@dataclass
class FlatFileResult:
    records: list[RawMember] = field(default_factory=list)
    rejects: list[RawReject] = field(default_factory=list)


def feed_date_from_name(name: str) -> date:
    match = _FILE_NAME.search(name)
    if not match:
        raise FileNameError(f"{name!r} does not match <name>_<YYYYMMDD>[_<HHMMSS[TT]>].<ext>")
    try:
        feed_date = datetime.strptime(match["date"], "%Y%m%d").date()
        if match["time"]:
            datetime.strptime(match["time"], "%H%M%S")
    except ValueError as exc:
        raise FileNameError(f"{name!r} carries an invalid date or time") from exc
    return feed_date


def read_flat_file(path: Path, spec: SourceSpec = FLAT_FILE) -> FlatFileResult:
    path = Path(path)
    feed_date = feed_date_from_name(path.name)
    result = FlatFileResult()
    header: list[str] | None = None

    # Decoded line by line: one bad byte rejects one line, not the whole file.
    with path.open("rb") as handle:
        for line_no, raw_bytes in enumerate(handle, start=1):
            try:
                line = raw_bytes.decode("utf-8").rstrip("\r\n")
            except UnicodeDecodeError:
                if header is None:
                    # Without a readable header no row can be mapped: fail the file
                    # (the pipeline quarantines it) instead of rejecting every row
                    # one by one as "detail record before header".
                    raise ValueError(f"line {line_no}: header is not valid UTF-8") from None
                printable = raw_bytes.decode("utf-8", errors="replace").rstrip("\r\n")
                result.rejects.append(
                    RawReject(spec.name, path.name, line_no, printable, "line is not valid UTF-8")
                )
                continue
            if line_no == 1:
                line = line.removeprefix("﻿")  # tolerate a UTF-8 byte-order mark
            if not line.strip():
                continue
            record_type, fields = _split(line)

            def reject(reason: str, line_no: int = line_no, line: str = line) -> None:
                result.rejects.append(RawReject(spec.name, path.name, line_no, line, reason))

            if record_type == "H" and header is not None:
                reject("duplicate header record")
            elif record_type == "H":
                header = fields
                _check_header(header, spec)
            elif record_type == "D":
                if header is None:
                    reject("detail record before header")
                elif len(fields) != len(header):
                    reject(f"expected {len(header)} fields, got {len(fields)}")
                else:
                    result.records.append(
                        RawMember(
                            source=spec.name,
                            source_file=path.name,
                            record_no=line_no,
                            feed_date=feed_date,
                            values=_to_canonical(header, fields, spec),
                        )
                    )
            else:
                reject(f"unknown record type {record_type!r}")
    return result


def _split(line: str) -> tuple[str, list[str]]:
    parts = line.lstrip("|").split("|")
    return parts[0].strip().upper(), [p.strip() for p in parts[1:]]


def _check_header(header: list[str], spec: SourceSpec) -> None:
    missing = [c for c in MANDATORY_HEADER_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"header is missing mandatory columns: {', '.join(missing)}")
    duplicates = sorted({c for c in header if c and header.count(c) > 1})
    if duplicates:  # the later column would silently overwrite the earlier one
        raise ValueError(f"duplicate header column(s): {', '.join(duplicates)}")
    # Schema drift: a column the layout does not define would otherwise be
    # dropped silently (landing stores mapped columns only), so fail the file.
    unknown = [c for c in header if c and c not in spec.column_map]
    if unknown:
        raise ValueError(f"unknown header column(s), not in the layout: {', '.join(unknown)}")


def _to_canonical(header: list[str], fields: list[str], spec: SourceSpec) -> dict[str, str | None]:
    values: dict[str, str | None] = dict.fromkeys(MEMBER_FIELDS)
    for column, raw in zip(header, fields, strict=True):
        canonical = spec.column_map.get(column)
        if canonical:
            text = raw.strip()
            values[canonical] = text or None
    return values
