from datetime import date
from pathlib import Path

import pytest

from skypoints.extracts import read_extract
from skypoints.sources import SOURCES

EXTRACTS = Path(__file__).parents[1] / "data" / "sample" / "extracts"
FEED = date(2024, 1, 15)


def by_name(records):
    return {r.get("member_name"): r for r in records}


class TestReadExtract:
    def test_reads_usa_csv_into_canonical_columns(self):
        records = by_name(read_extract(EXTRACTS / "USA.csv", SOURCES["usa_extract"], FEED))
        sam = records["Sam"]
        assert sam.source == "usa_extract"
        assert sam.get("tier_code") == "PLT"
        assert sam.get("enrollment_date") == "6152022"
        assert sam.get("country") == "USA"  # constant supplied by the source spec

    def test_namespaces_country_local_ids(self):
        # USA #1 (Sam) and AUS #1 (Mike) are different people.
        usa = read_extract(EXTRACTS / "USA.csv", SOURCES["usa_extract"], FEED)
        aus = read_extract(EXTRACTS / "AUS.xlsx", SOURCES["aus_extract"], FEED)
        assert usa[0].get("member_id") == "USA-1"
        assert aus[0].get("member_id") == "AUS-1"

    def test_reads_ind_with_member_type(self):
        records = by_name(read_extract(EXTRACTS / "IND.csv", SOURCES["ind_extract"], FEED))
        assert records["Rahul"].get("member_type") == "C"
        assert records["Vikas"].get("dob") == "12/1/1998"

    def test_reads_aus_xlsx_and_renders_native_dates_as_iso_text(self):
        records = by_name(read_extract(EXTRACTS / "AUS.xlsx", SOURCES["aus_extract"], FEED))
        assert records["Mike"].get("dob") == "NULL"
        assert records["Mike"].get("enrollment_date") == "2022-05-11"
        assert records["Jonnathan"].get("enrollment_date") == "2021-13-13"
        assert records["Cristina"].get("dob") == "1998-03-12"

    def test_record_no_is_spreadsheet_row(self):
        records = read_extract(EXTRACTS / "IND.csv", SOURCES["ind_extract"], FEED)
        assert [r.record_no for r in records] == [2, 3, 4]

    def test_missing_mapped_column_fails_fast(self, tmp_path):
        path = tmp_path / "USA.csv"
        path.write_text("ID,Name\n1,Sam\n", encoding="utf-8")
        with pytest.raises(ValueError, match="EnrollmentDate"):
            read_extract(path, SOURCES["usa_extract"], FEED)

    def test_unsupported_extension(self, tmp_path):
        path = tmp_path / "USA.parquet"
        path.write_bytes(b"")
        with pytest.raises(ValueError, match="unsupported"):
            read_extract(path, SOURCES["usa_extract"], FEED)


def test_unknown_extract_column_fails_the_file(tmp_path):
    path = tmp_path / "USA.csv"
    path.write_text(
        "ID,Name,TierCode,EnrollmentDate,FlightDate,Email\n1,Sam,PLT,6152022,8202022,x@y\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown column.*Email"):
        read_extract(path, SOURCES["usa_extract"], FEED)


def test_aus_text_dates_are_day_first():
    from skypoints.dates import parse_date

    assert parse_date("05/11/2022", SOURCES["aus_extract"].formats_for("last_flight_date")) == date(
        2022, 11, 5
    )


def test_duplicate_extract_column_fails_the_file(tmp_path):
    path = tmp_path / "USA.csv"
    path.write_text(
        "ID,Name,TierCode,EnrollmentDate,FlightDate,ID\n1,Sam,PLT,6152022,8202022,9\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="duplicate column.*ID"):
        read_extract(path, SOURCES["usa_extract"], FEED)


def test_optional_extract_column_may_be_absent(tmp_path):
    path = tmp_path / "USA.csv"
    path.write_text("ID,Name,EnrollmentDate\n1,Sam,6152022\n", encoding="utf-8")
    records = read_extract(path, SOURCES["usa_extract"], FEED)
    assert records[0].get("tier_code") is None and records[0].get("member_name") == "Sam"


def test_mandatory_extract_column_must_be_present(tmp_path):
    path = tmp_path / "USA.csv"
    path.write_text("ID,TierCode\n1,PLT\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Name.*EnrollmentDate|EnrollmentDate.*Name"):
        read_extract(path, SOURCES["usa_extract"], FEED)


class TestCellCounts:
    """Same contract as the flat file: a malformed row is rejected, never reshaped."""

    def read(self, tmp_path, text):
        path = tmp_path / "USA.csv"
        path.write_text(text, encoding="utf-8")
        rejects = []
        records = read_extract(path, SOURCES["usa_extract"], FEED, rejects=rejects)
        return records, rejects

    def test_extra_non_blank_cell_rejects_the_row(self, tmp_path):
        records, rejects = self.read(
            tmp_path, "ID,Name,TierCode,EnrollmentDate,FlightDate\n1,Sam,PLT,6152022,8202022,LATE\n"
        )
        assert records == []
        assert rejects[0].record_no == 2 and "expected 5 cells, got 6" in rejects[0].reason

    def test_short_row_is_rejected(self, tmp_path):
        records, rejects = self.read(
            tmp_path, "ID,Name,TierCode,EnrollmentDate,FlightDate\n2,John\n"
        )
        assert records == [] and "expected 5 cells, got 2" in rejects[0].reason

    def test_trailing_blank_cells_are_fine(self, tmp_path):
        records, rejects = self.read(
            tmp_path, "ID,Name,TierCode,EnrollmentDate,FlightDate\n1,Sam,PLT,6152022,8202022,,\n"
        )
        assert len(records) == 1 and rejects == []

    def test_value_under_a_blank_header_rejects_the_row(self, tmp_path):
        records, rejects = self.read(
            tmp_path,
            "ID,Name,TierCode,EnrollmentDate,FlightDate,\n1,Sam,PLT,6152022,8202022,oops\n",
        )
        assert records == [] and "no header" in rejects[0].reason
