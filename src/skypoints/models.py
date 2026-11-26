"""Records passed between pipeline layers.

``RawMember`` is the landing-layer shape: every business value is kept as text,
exactly as received, so nothing is lost before validation. Typing happens in
staging (``StagedMember``), where failures become reject reasons, not exceptions.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

# Canonical business columns, in landing-table order.
MEMBER_FIELDS: tuple[str, ...] = (
    "member_name",
    "member_id",
    "enrollment_date",
    "last_flight_date",
    "tier_code",
    "agent_name",
    "state",
    "country",
    "post_code",
    "dob",
    "is_active",
    "member_type",
)


@dataclass(frozen=True)
class RawMember:
    source: str
    source_file: str
    record_no: int
    feed_date: date
    values: dict[str, str | None]

    def get(self, name: str) -> str | None:
        return self.values.get(name)


@dataclass(frozen=True)
class RawReject:
    """A line/row that could not even be split into fields."""

    source: str
    source_file: str
    record_no: int
    raw_line: str
    reason: str


@dataclass
class StagedMember:
    source: str
    source_file: str
    record_no: int
    feed_date: date
    member_id: str | None
    member_name: str | None
    enrollment_date: date | None
    last_flight_date: date | None
    tier_code: str | None
    agent_name: str | None
    state: str | None
    country: str | None
    post_code: str | None
    dob: date | None
    is_active: str | None
    member_type: str | None
    age: int | None
    stale_member: bool | None
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def is_valid(self) -> bool:
        return not self.errors
