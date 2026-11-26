"""Per-source configuration: column mapping, date formats and constants.

Adding a new country feed is a config change here, not new parsing code. Date
formats are declared per source and per column because the feeds disagree
(``20101012`` vs ``6152022`` vs ``3/5/2022``) and guessing day/month order is unsafe.

Assumption: the flat file's 8-digit DOB (``03051985``) is MMDDYYYY, matching the
US-style source in the sample. If the design document says otherwise, change it here.
"""

from __future__ import annotations

from dataclasses import dataclass, field

DATE_FIELDS = ("enrollment_date", "last_flight_date", "dob")


@dataclass(frozen=True)
class SourceSpec:
    name: str
    column_map: dict[str, str]  # source column header -> canonical field
    date_formats: dict[str, tuple[str, ...]]  # canonical date field -> formats, in order
    constants: dict[str, str] = field(default_factory=dict)
    # Country extracts number members 1, 2, 3... locally. Prefixing keeps
    # AUS #1 and USA #1 apart when everything is keyed on member_id.
    id_namespace: str | None = None

    def formats_for(self, field_name: str) -> tuple[str, ...]:
        return self.date_formats[field_name]


FLAT_FILE = SourceSpec(
    name="flat_file",
    column_map={
        "Member_Name": "member_name",
        "Member_Id": "member_id",
        "Enrollment_Date": "enrollment_date",
        "Last_Flight_Date": "last_flight_date",
        "Tier_Code": "tier_code",
        "Agent_Name": "agent_name",
        "State": "state",
        "Country": "country",
        "Post_Code": "post_code",
        "DOB": "dob",
        "Is_Active": "is_active",
    },
    date_formats={
        "enrollment_date": ("%Y%m%d",),
        "last_flight_date": ("%Y%m%d",),
        "dob": ("%m%d%Y",),
    },
)

AUS_EXTRACT = SourceSpec(
    name="aus_extract",
    column_map={
        "Unique ID": "member_id",
        "Member Name": "member_name",
        "Tier Type": "tier_code",
        "Date of Birth": "dob",
        "Date of Enrollment": "enrollment_date",
        "Date of Flight": "last_flight_date",
    },
    # Native Excel dates bypass these; text cells are read the Australian way,
    # day first (05/11/2022 is 5 November).
    date_formats={f: ("%Y-%m-%d", "%d/%m/%Y") for f in DATE_FIELDS},
    constants={"country": "AUS"},
    id_namespace="AUS",
)

USA_EXTRACT = SourceSpec(
    name="usa_extract",
    column_map={
        "ID": "member_id",
        "Name": "member_name",
        "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date",
        "FlightDate": "last_flight_date",
    },
    date_formats={f: ("%m%d%Y",) for f in DATE_FIELDS},
    constants={"country": "USA"},
    id_namespace="USA",
)

IND_EXTRACT = SourceSpec(
    name="ind_extract",
    column_map={
        "ID": "member_id",
        "Name": "member_name",
        "DOB": "dob",
        "TierCode": "tier_code",
        "EnrollmentDate": "enrollment_date",
        "Individual or Corporate": "member_type",
        "Flight Date": "last_flight_date",
    },
    date_formats={f: ("%m/%d/%Y",) for f in DATE_FIELDS},
    constants={"country": "IND"},
    id_namespace="IND",
)

SOURCES: dict[str, SourceSpec] = {
    s.name: s for s in (FLAT_FILE, AUS_EXTRACT, USA_EXTRACT, IND_EXTRACT)
}

# File-name stem -> source, for discovering extracts in a directory.
EXTRACT_FILES: dict[str, str] = {"AUS": "aus_extract", "USA": "usa_extract", "IND": "ind_extract"}
