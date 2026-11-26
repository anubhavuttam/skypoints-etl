"""Reader for the per-country extracts (CSV and XLSX).

Rows are mapped onto the canonical member columns using the source's
``SourceSpec``. Values stay text, as in the landing layer: Excel date cells are
rendered as ISO ``YYYY-MM-DD`` text, so staging parses every source the same way.
"""

from __future__ import annotations

import csv
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path

from openpyxl import load_workbook

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.sources import SourceSpec
from skypoints.staging import MANDATORY


def read_extract(path: Path, spec: SourceSpec, feed_date: date) -> list[RawMember]:
    path = Path(path)
    rows = _iter_rows(path)
    header = [str(h).strip() if h is not None else "" for h in next(rows, [])]
    # Only columns feeding a mandatory field are required; optional ones (DOB,
    # flight date, tier, ...) may be absent, as Post_Code may in the flat file.
    required = [c for c, field in spec.column_map.items() if field in MANDATORY]
    missing = [c for c in required if c not in header]
    if missing:
        raise ValueError(f"{path.name}: missing expected columns: {', '.join(missing)}")
    duplicates = sorted({c for c in header if c and header.count(c) > 1})
    if duplicates:
        raise ValueError(f"{path.name}: duplicate column(s): {', '.join(duplicates)}")
    unknown = [c for c in header if c and c not in spec.column_map]
    if unknown:  # schema drift: never drop a column silently
        raise ValueError(
            f"{path.name}: unknown column(s) not in the source config: {', '.join(unknown)}"
        )

    records = []
    for row_no, row in enumerate(rows, start=2):
        if all(_is_blank(v) for v in row):
            continue
        values: dict[str, str | None] = dict.fromkeys(MEMBER_FIELDS)
        for column, raw in zip(header, row, strict=False):
            canonical = spec.column_map.get(column)
            if canonical:
                values[canonical] = _to_text(raw)
        values.update(spec.constants)
        if spec.id_namespace and values["member_id"]:
            values["member_id"] = f"{spec.id_namespace}-{values['member_id']}"
        records.append(RawMember(spec.name, path.name, row_no, feed_date, values))
    return records


def _iter_rows(path: Path) -> Iterator[list[object]]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as handle:
            yield from csv.reader(handle)
    elif suffix in {".xlsx", ".xlsm"}:
        workbook = load_workbook(path, read_only=True, data_only=True)
        try:
            for row in workbook.worksheets[0].iter_rows(values_only=True):
                yield list(row)
        finally:
            workbook.close()
    else:
        raise ValueError(f"{path.name}: unsupported extract type {suffix!r}")


def _to_text(value: object) -> str | None:
    if _is_blank(value):
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _is_blank(value: object) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())
