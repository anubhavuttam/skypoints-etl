"""Date parsing that tolerates the formats seen across SkyPoints source feeds.

Every source declares its own formats (see ``skypoints.sources``); nothing here
guesses between day-first and month-first, because "03051985" is ambiguous and a
wrong guess silently corrupts data. Unparseable values raise ``InvalidDate`` so the
caller can route the row to the reject table instead of loading a bad date.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime

NULL_TOKENS = frozenset({"", "NULL", "NONE", "NA", "N/A"})

# Formats with no separators always render to 8 digits (e.g. %Y%m%d, %m%d%Y).
_COMPACT_WIDTH = 8


class InvalidDate(ValueError):
    """Raised when a non-null value matches none of the allowed formats."""


def is_null(value: object) -> bool:
    return value is None or (isinstance(value, str) and value.strip().upper() in NULL_TOKENS)


def parse_date(value: object, formats: Sequence[str]) -> date | None:
    """Parse ``value`` with the first matching format.

    Returns ``None`` for null-like values. Native ``date``/``datetime`` values (as
    read from Excel) pass through.

    Compact formats (no separators, e.g. ``%Y%m%d``) must match exactly 8 digits;
    ``strptime`` alone would read "2010101" as 2010-10-01. The one repair: for
    formats that start with the month or day, a 7-digit value is left-padded, since
    those dates lose a leading zero when stored as a number ("3051985"). Year-first
    values are never padded; "2010101" is a truncated date, not the year 201.
    """
    if not formats:
        raise ValueError("at least one date format is required")
    if is_null(value):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value

    text = str(value).strip()
    for fmt in formats:
        candidate = text
        if _is_compact(fmt):
            if not text.isdigit():
                continue
            if len(text) == _COMPACT_WIDTH - 1 and fmt[:2] in {"%m", "%d"}:
                candidate = text.zfill(_COMPACT_WIDTH)
            if len(candidate) != _COMPACT_WIDTH:
                continue
        try:
            return datetime.strptime(candidate, fmt).date()
        except ValueError:
            continue
    raise InvalidDate(f"{text!r} does not match any of {list(formats)}")


def _is_compact(fmt: str) -> bool:
    return all(part in {"%Y", "%m", "%d"} for part in _directives(fmt)) and len(fmt) == 6


def _directives(fmt: str) -> list[str]:
    return [fmt[i : i + 2] for i in range(0, len(fmt), 2)]
