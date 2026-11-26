from datetime import date
from pathlib import Path

import pytest

from skypoints.flat_file import FileNameError, feed_date_from_name, read_flat_file

SAMPLE = Path(__file__).parents[1] / "data" / "sample" / "members_20240115.txt"

HEADER = (
    "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name"
    "|State|Country|DOB|Is_Active"
)


def write(tmp_path: Path, *lines: str, name: str = "members_20240115.txt") -> Path:
    path = tmp_path / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


class TestFeedDateFromName:
    def test_extracts_yyyymmdd(self):
        assert feed_date_from_name("members_20240115.txt") == date(2024, 1, 15)

    @pytest.mark.parametrize(
        "name", ["members_20240115_103000.txt", "members_20240115_10300045.txt"]
    )
    def test_accepts_optional_hhmmss_tt_time(self, name):
        # The design document lists "YYYYMMDD, HHMMSSTT" for file date/time.
        assert feed_date_from_name(name) == date(2024, 1, 15)

    def test_fixed_width_names_sort_chronologically(self):
        names = ["members_20240115_183000.txt", "members_20240115_090000.txt"]
        assert sorted(names) == ["members_20240115_090000.txt", "members_20240115_183000.txt"]

    @pytest.mark.parametrize(
        "name",
        [
            "members.txt",
            "members_2024.txt",
            "members_20241315.txt",
            "members_20240115_256000.txt",  # hour 25
            "members_20240115_1030.txt",  # time must be HHMMSS
        ],
    )
    def test_rejects_names_off_spec(self, name):
        with pytest.raises(FileNameError):
            feed_date_from_name(name)


class TestReadFlatFile:
    def test_reads_sample_file(self):
        result = read_flat_file(SAMPLE)
        assert len(result.records) == 5
        assert result.rejects == []
        elena = result.records[0]
        assert elena.source == "flat_file"
        assert elena.feed_date == date(2024, 1, 15)
        assert elena.record_no == 2  # line number, header is line 1
        assert elena.get("member_name") == "Elena"
        assert elena.get("member_id") == "223457"
        assert elena.get("dob") == "03051985"
        assert elena.get("country") == "USA"

    def test_values_stay_raw_text(self):
        record = read_flat_file(SAMPLE).records[0]
        assert record.get("enrollment_date") == "20101012"

    def test_columns_missing_from_header_are_none(self):
        # The sample header has no Post_Code although the layout lists it.
        record = read_flat_file(SAMPLE).records[0]
        assert record.get("post_code") is None

    def test_blank_fields_become_none(self, tmp_path):
        path = write(tmp_path, HEADER, "|D|Elena|223457|20101012||GLD||CA|USA||A")
        record = read_flat_file(path).records[0]
        assert record.get("last_flight_date") is None
        assert record.get("agent_name") is None

    def test_wrong_field_count_is_rejected_not_fatal(self, tmp_path):
        path = write(
            tmp_path,
            HEADER,
            "|D|Elena|223457",
            "|D|Ravi|223458|20101012|20121013|SLV|Sam|TN|IND|03051985|A",
        )
        result = read_flat_file(path)
        assert [r.get("member_name") for r in result.records] == ["Ravi"]
        assert len(result.rejects) == 1
        assert result.rejects[0].record_no == 2
        assert "expected 10 fields, got 2" in result.rejects[0].reason

    def test_unknown_record_type_is_rejected(self, tmp_path):
        path = write(tmp_path, HEADER, "|X|junk")
        result = read_flat_file(path)
        assert result.records == []
        assert "record type" in result.rejects[0].reason

    def test_detail_before_header_is_rejected(self, tmp_path):
        path = write(tmp_path, "|D|Elena|223457|20101012|20121013|GLD|Sam|CA|USA|03051985|A")
        result = read_flat_file(path)
        assert result.records == []
        assert "before header" in result.rejects[0].reason

    def test_second_header_is_rejected_and_first_kept(self, tmp_path):
        path = write(
            tmp_path,
            HEADER,
            "|H|Member_Id|Member_Name|Enrollment_Date",
            "|D|Elena|223457|20101012|20121013|GLD|Sam|CA|USA|03051985|A",
        )
        result = read_flat_file(path)
        assert result.records[0].get("member_name") == "Elena"
        assert result.rejects[0].reason == "duplicate header record"

    def test_header_missing_mandatory_column_fails_the_file(self, tmp_path):
        path = write(tmp_path, "|H|Member_Name|Enrollment_Date")
        with pytest.raises(ValueError, match="Member_Id"):
            read_flat_file(path)

    def test_ignores_blank_lines(self, tmp_path):
        path = write(
            tmp_path, HEADER, "", "|D|Elena|223457|20101012|20121013|GLD|Sam|CA|USA|03051985|A", ""
        )
        assert len(read_flat_file(path).records) == 1


def test_header_names_are_trimmed(tmp_path):
    path = tmp_path / "members_20240115.txt"
    path.write_text(
        "|H| Member_Name | Member_Id |Enrollment_Date\n|D| Elena | 223457 |20101012\n",
        encoding="utf-8",
    )
    record = read_flat_file(path).records[0]
    assert (record.get("member_name"), record.get("member_id")) == ("Elena", "223457")


def test_non_utf8_line_is_rejected_and_the_rest_of_the_file_loads(tmp_path):
    path = tmp_path / "members_20240115.txt"
    path.write_bytes(
        b"|H|Member_Name|Member_Id|Enrollment_Date\n|D|Ren\xe9|1|20101012\n|D|Ok|2|20101012\n"
    )
    result = read_flat_file(path)
    assert [r.get("member_name") for r in result.records] == ["Ok"]
    assert result.rejects[0].record_no == 2
    assert result.rejects[0].reason == "line is not valid UTF-8"


def test_undecodable_header_fails_the_file_not_every_row(tmp_path):
    path = tmp_path / "members_20240115.txt"
    path.write_bytes(b"|H|Member_Name|Member_Id|Enrollment_Date\xff\n|D|Elena|1|20101012\n")
    with pytest.raises(ValueError, match="header is not valid UTF-8"):
        read_flat_file(path)


def test_unknown_header_column_fails_the_file_instead_of_dropping_data(tmp_path):
    path = write(
        tmp_path,
        HEADER + "|PostCode",
        "|D|Elena|223457|20101012|20121013|GLD|Sam|CA|USA|03051985|A|90210",
    )
    with pytest.raises(ValueError, match="unknown header column.*PostCode"):
        read_flat_file(path)


def test_duplicate_header_column_fails_the_file(tmp_path):
    path = write(
        tmp_path,
        "|H|Member_Name|Member_Id|Member_Id|Enrollment_Date",
        "|D|Elena|223457|999999|20101012",
    )
    with pytest.raises(ValueError, match="duplicate header column.*Member_Id"):
        read_flat_file(path)
