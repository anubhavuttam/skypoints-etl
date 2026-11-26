"""Landing -> staging: type the raw text, derive Age / Stale_Member, validate.

Record-level rules live here; set-level rules (key uniqueness) live in
``skypoints.validation``. A rule never raises: it appends to ``errors`` (row is
rejected and kept out of the target tables) or ``warnings`` (row loads, issue is
reported). Every rejected row stays queryable in the staging/reject table with its
reasons, so nothing is silently dropped.

Derivations are computed as of the feed date, not the wall clock, so re-running a
historical feed reproduces the same Age and Stale_Member values.
"""

from __future__ import annotations

from datetime import date

from skypoints.countries import UnknownCountry, normalize_country
from skypoints.dates import InvalidDate, is_null, parse_date
from skypoints.models import RawMember, StagedMember
from skypoints.sources import DATE_FIELDS, SOURCES

STALE_AFTER_DAYS = 90
MAX_PLAUSIBLE_AGE = 120
# Guards against mis-parsed or sentinel dates (0001-01-01, 1800-01-01, ...).
EARLIEST_PLAUSIBLE_DATE = date(1900, 1, 1)

MANDATORY = ("member_name", "member_id", "enrollment_date")

# Field lengths from the detail record layout.
MAX_LENGTH = {
    "member_name": 255,
    "member_id": 18,
    "tier_code": 5,
    "agent_name": 255,
    "state": 5,
    "country": 5,
    "post_code": 5,
    "is_active": 1,
    # Not in the layout; the IND extract sends it. CHAR(1) in the targets.
    "member_type": 1,
}

KNOWN_TIERS = frozenset({"SLV", "GLD", "PLT"})
KNOWN_ACTIVE_FLAGS = frozenset({"A", "I"})
KNOWN_MEMBER_TYPES = frozenset({"I", "C"})  # Individual / Corporate
# The flat-file sample's IDs are 6 digits; 22345 and 2256 look truncated.
EXPECTED_MEMBER_ID_DIGITS = 6

_UPPERCASE_FIELDS = ("tier_code", "state", "is_active", "member_type")

# Free-text names: only blank or a literal NULL means missing. "Na" is a real
# (Korean) surname and must not be read as the N/A token that coded fields use.
FREE_TEXT_FIELDS = frozenset({"member_name", "agent_name"})
FREE_TEXT_NULL_TOKENS = frozenset({"", "NULL"})


def age_on(dob: date | None, as_of: date) -> int | None:
    if dob is None:
        return None
    had_birthday = (as_of.month, as_of.day) >= (dob.month, dob.day)
    return as_of.year - dob.year - (0 if had_birthday else 1)


def is_stale(last_flight: date | None, as_of: date) -> bool | None:
    if last_flight is None:
        return None
    return (as_of - last_flight).days > STALE_AFTER_DAYS


def stage(raw: RawMember, as_of: date | None = None) -> StagedMember:
    as_of = as_of or raw.feed_date
    spec = SOURCES[raw.source]
    errors: list[str] = []
    warnings: list[str] = []

    text = {k: _clean(k, v) for k, v in raw.values.items()}
    for name in _UPPERCASE_FIELDS:
        if text.get(name):
            text[name] = text[name].upper()

    for name in MANDATORY:
        if text.get(name) is None:
            errors.append(f"{name} is mandatory")

    for name, limit in MAX_LENGTH.items():
        value = text.get(name)
        if value is not None and len(value) > limit:
            errors.append(f"{name} exceeds {limit} characters: {value!r}")

    dates: dict[str, date | None] = {}
    for name in DATE_FIELDS:
        try:
            dates[name] = parse_date(text.get(name), spec.formats_for(name))
        except InvalidDate as exc:
            dates[name] = None
            errors.append(f"{name}: {exc}")

    country = _check_country(text.get("country"), errors, warnings)
    _check_post_code(text.get("post_code"), errors)
    _check_chronology(dates, raw.feed_date, errors)

    age = age_on(dates["dob"], as_of)
    if age is not None and age < 0:
        warnings.append(f"as-of date is before the date of birth: {as_of.isoformat()}")
        age = None
    if age is not None and age > MAX_PLAUSIBLE_AGE:
        warnings.append(f"age is implausible: {age}")

    _check_member_id_shape(text.get("member_id"), spec.id_namespace, warnings)
    if text.get("tier_code") and text["tier_code"] not in KNOWN_TIERS:
        warnings.append(f"tier_code is not a known tier: {text['tier_code']!r}")
    if text.get("is_active") and text["is_active"] not in KNOWN_ACTIVE_FLAGS:
        warnings.append(f"is_active is not A or I: {text['is_active']!r}")
    if text.get("member_type") and text["member_type"] not in KNOWN_MEMBER_TYPES:
        warnings.append(f"member_type is not I or C: {text['member_type']!r}")

    return StagedMember(
        source=raw.source,
        source_file=raw.source_file,
        record_no=raw.record_no,
        feed_date=raw.feed_date,
        member_id=text.get("member_id"),
        member_name=text.get("member_name"),
        enrollment_date=dates["enrollment_date"],
        last_flight_date=dates["last_flight_date"],
        tier_code=text.get("tier_code"),
        agent_name=text.get("agent_name"),
        state=text.get("state"),
        country=country,
        post_code=text.get("post_code"),
        dob=dates["dob"],
        is_active=text.get("is_active"),
        member_type=text.get("member_type"),
        age=age,
        stale_member=is_stale(dates["last_flight_date"], as_of),
        errors=errors,
        warnings=warnings,
    )


def _clean(field: str, value: str | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if field in FREE_TEXT_FIELDS:
        return None if text.upper() in FREE_TEXT_NULL_TOKENS else text
    return None if is_null(text) else text


def _check_country(raw: str | None, errors: list[str], warnings: list[str]) -> str | None:
    # Country is optional in the layout, but a member without one cannot be routed
    # to a country table, so it is quarantined rather than loaded nowhere.
    if raw is None:
        errors.append("country is required to route the member")
        return None
    try:
        iso3 = normalize_country(raw)
    except UnknownCountry:
        errors.append(f"country is not a known country code: {raw!r}")
        return None
    if iso3 != raw.upper():
        warnings.append(f"country code normalized: {raw!r} -> {iso3!r}")
    return iso3


def _check_post_code(value: str | None, errors: list[str]) -> None:
    if value is not None and not (value.isascii() and value.isdigit()):
        errors.append(f"post_code is not numeric: {value!r}")


def _check_chronology(dates: dict[str, date | None], feed_date: date, errors: list[str]) -> None:
    for name in ("dob", "enrollment_date", "last_flight_date"):
        value = dates[name]
        if value is not None and value > feed_date:
            errors.append(f"{name} is after the feed date: {value.isoformat()}")
        if value is not None and value < EARLIEST_PLAUSIBLE_DATE:
            errors.append(f"{name} is before 1900: {value.isoformat()}")
    enrolled, flown = dates["enrollment_date"], dates["last_flight_date"]
    if enrolled and flown and flown < enrolled:
        errors.append(
            f"last_flight_date is before enrollment: {flown.isoformat()} < {enrolled.isoformat()}"
        )


def _check_member_id_shape(
    member_id: str | None, namespace: str | None, warnings: list[str]
) -> None:
    if member_id is None or namespace is not None:
        return
    if member_id.isascii() and member_id.isdigit() and len(member_id) < EXPECTED_MEMBER_ID_DIGITS:
        warnings.append(
            f"member_id shorter than {EXPECTED_MEMBER_ID_DIGITS} digits, possibly truncated: "
            f"{member_id!r}"
        )
