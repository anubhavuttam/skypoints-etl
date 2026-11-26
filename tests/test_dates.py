from datetime import date, datetime

import pytest

from skypoints.dates import InvalidDate, parse_date


class TestParseDate:
    def test_parses_compact_iso(self):
        assert parse_date("20101012", ["%Y%m%d"]) == date(2010, 10, 12)

    def test_parses_us_compact_with_leading_zero(self):
        assert parse_date("03051985", ["%m%d%Y"]) == date(1985, 3, 5)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("3051985", date(1985, 3, 5)),
            (3051985, date(1985, 3, 5)),
            ("6152022", date(2022, 6, 15)),
        ],
    )
    def test_restores_leading_zero_lost_by_numeric_coercion(self, raw, expected):
        # Staging shows DOB "3051985" and USA.csv "6152022": a CHAR(8) date
        # went through a numeric type somewhere and lost its leading zero.
        assert parse_date(raw, ["%m%d%Y"]) == expected

    def test_tries_formats_in_order(self):
        assert parse_date("2022-05-11", ["%m/%d/%Y", "%Y-%m-%d"]) == date(2022, 5, 11)

    def test_parses_slash_dates_without_padding(self):
        assert parse_date("3/5/2022", ["%m/%d/%Y"]) == date(2022, 3, 5)

    def test_passes_through_native_dates(self):
        assert parse_date(date(2022, 1, 5), ["%Y%m%d"]) == date(2022, 1, 5)
        assert parse_date(datetime(2022, 1, 5, 13, 0), ["%Y%m%d"]) == date(2022, 1, 5)

    @pytest.mark.parametrize("raw", [None, "", "   ", "NULL", "null", "N/A", "NA", "None"])
    def test_null_tokens_become_none(self, raw):
        assert parse_date(raw, ["%Y%m%d"]) is None

    def test_strips_whitespace(self):
        assert parse_date(" 20101012 ", ["%Y%m%d"]) == date(2010, 10, 12)

    def test_rejects_impossible_month(self):
        # AUS.xlsx enrollment date for Jonnathan.
        with pytest.raises(InvalidDate, match="2021-13-13"):
            parse_date("2021-13-13", ["%Y-%m-%d"])

    def test_rejects_unmatched_format(self):
        with pytest.raises(InvalidDate):
            parse_date("12/30/2021", ["%Y%m%d"])

    def test_requires_at_least_one_format(self):
        with pytest.raises(ValueError):
            parse_date("20101012", [])


class TestLeadingZeroRepairScope:
    """Only month-first or day-first compact formats can lose a leading zero."""

    def test_truncated_yyyymmdd_is_not_padded_into_year_201(self):
        # "2010101" is a truncated 20101012-style date, not 0201-01-01.
        with pytest.raises(InvalidDate):
            parse_date("2010101", ["%Y%m%d"])

    def test_day_first_compact_format_is_repaired(self):
        assert parse_date("5031985", ["%d%m%Y"]) == date(1985, 3, 5)
