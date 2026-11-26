"""Country code normalization and target-table naming.

Source systems send a mix of ISO alpha-2, alpha-3 and home-grown codes ("AU",
"AUS", "PHIL"). Everything is normalized to ISO 3166-1 alpha-3 before routing, so a
member in "AU" and a member in "AUS" land in the same table.
"""

from __future__ import annotations


class UnknownCountry(ValueError):
    """Raised for a country code with no known mapping."""


# ISO3 -> human-readable name used in the target table name (Table_India, ...).
COUNTRIES: dict[str, str] = {
    "AUS": "Australia",
    "CAN": "Canada",
    "IND": "India",
    "PHL": "Philippines",
    "USA": "USA",
}

_ALIASES: dict[str, str] = {
    "AU": "AUS",
    "CA": "CAN",
    "IN": "IND",
    "PH": "PHL",
    "PHIL": "PHL",
    "US": "USA",
}


def normalize_country(raw: object) -> str:
    code = str(raw or "").strip().upper()
    code = _ALIASES.get(code, code)
    if code not in COUNTRIES:
        raise UnknownCountry(f"unknown country code {raw!r}")
    return code


def target_table_for(iso3: str) -> str:
    if iso3 not in COUNTRIES:
        raise UnknownCountry(f"{iso3!r} is not a normalized ISO3 code")
    return f"table_{COUNTRIES[iso3].lower()}"
