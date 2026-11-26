from datetime import date

import pytest

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.staging import STALE_AFTER_DAYS, age_on, is_stale, stage

FEED = date(2024, 1, 15)


def raw(source: str = "flat_file", **overrides) -> RawMember:
    values = dict.fromkeys(MEMBER_FIELDS)
    values.update(
        member_name="Elena",
        member_id="223457",
        enrollment_date="20101012",
        last_flight_date="20231201",
        tier_code="GLD",
        agent_name="Sam",
        state="CA",
        country="USA",
        dob="03051985",
        is_active="A",
    )
    values.update(overrides)
    return RawMember(source, "members_20240115.txt", 2, FEED, values)


class TestAge:
    def test_counts_full_years(self):
        assert age_on(date(1985, 3, 5), date(2024, 1, 15)) == 38

    def test_birthday_today_counts(self):
        assert age_on(date(1985, 3, 5), date(2024, 3, 5)) == 39

    def test_day_before_birthday(self):
        assert age_on(date(1985, 3, 5), date(2024, 3, 4)) == 38

    def test_leap_day_birthday(self):
        assert age_on(date(2000, 2, 29), date(2023, 2, 28)) == 22
        assert age_on(date(2000, 2, 29), date(2023, 3, 1)) == 23

    def test_unknown_dob(self):
        assert age_on(None, FEED) is None


class TestStale:
    def test_threshold_is_90_days(self):
        assert STALE_AFTER_DAYS == 90

    def test_exactly_90_days_is_not_stale(self):
        assert is_stale(date(2023, 10, 17), FEED) is False  # 90 days before 2024-01-15

    def test_91_days_is_stale(self):
        assert is_stale(date(2023, 10, 16), FEED) is True

    def test_never_flown_is_unknown(self):
        assert is_stale(None, FEED) is None


class TestStage:
    def test_types_and_derives_a_clean_record(self):
        staged = stage(raw())
        assert staged.is_valid, staged.errors
        assert staged.member_id == "223457"
        assert staged.enrollment_date == date(2010, 10, 12)
        assert staged.dob == date(1985, 3, 5)
        assert staged.age == 38
        assert staged.stale_member is False
        assert staged.country == "USA"

    def test_derivations_use_feed_date_not_wall_clock(self):
        # Re-running an old feed must reproduce the same Age / Stale flag.
        assert stage(raw(last_flight_date="20121013")).stale_member is True
        assert stage(raw()).age == 38

    def test_explicit_as_of_overrides_feed_date(self):
        assert stage(raw(), as_of=date(2030, 1, 1)).age == 44

    def test_sample_flat_file_flight_date_is_stale(self):
        assert stage(raw(last_flight_date="20121013")).stale_member is True

    def test_normalizes_country_alias_with_warning(self):
        staged = stage(raw(country="AU"))
        assert staged.country == "AUS"
        assert any("AU" in w for w in staged.warnings)

    @pytest.mark.parametrize("field", ["member_name", "member_id", "enrollment_date"])
    def test_mandatory_fields(self, field):
        staged = stage(raw(**{field: None}))
        assert not staged.is_valid
        assert f"{field} is mandatory" in staged.errors

    def test_null_token_counts_as_missing(self):
        staged = stage(raw(member_name="NULL"))
        assert "member_name is mandatory" in staged.errors

    def test_invalid_date_is_an_error_not_an_exception(self):
        staged = stage(raw("aus_extract", enrollment_date="2021-13-13"))
        assert not staged.is_valid
        assert staged.enrollment_date is None
        assert any("enrollment_date" in e and "2021-13-13" in e for e in staged.errors)

    def test_null_optional_date_is_fine(self):
        staged = stage(
            raw(
                "aus_extract",
                dob="NULL",
                enrollment_date="2022-05-11",
                last_flight_date="2022-08-01",
            )
        )
        assert staged.is_valid, staged.errors
        assert staged.dob is None
        assert staged.age is None

    def test_restores_lost_leading_zero(self):
        assert stage(raw(dob="3051985")).dob == date(1985, 3, 5)

    def test_unknown_country_is_rejected(self):
        staged = stage(raw(country="XX"))
        assert staged.errors == ["country is not a known country code: 'XX'"]

    def test_missing_country_is_rejected_because_it_cannot_be_routed(self):
        staged = stage(raw(country=None))
        assert staged.errors == ["country is required to route the member"]

    def test_field_length_limits(self):
        staged = stage(raw(member_id="1" * 19, tier_code="GOLDEN"))
        assert any("member_id exceeds 18" in e for e in staged.errors)
        assert any("tier_code exceeds 5" in e for e in staged.errors)

    def test_post_code_must_be_numeric(self):
        assert stage(raw(post_code="9A21")).errors == ["post_code is not numeric: '9A21'"]
        assert stage(raw(post_code="90210")).post_code == "90210"

    def test_future_dob_is_rejected(self):
        staged = stage(raw(dob="03052030"))
        assert any("dob is after the feed date" in e for e in staged.errors)

    def test_future_enrollment_is_rejected(self):
        staged = stage(raw(enrollment_date="20250101"))
        assert any("enrollment_date is after the feed date" in e for e in staged.errors)

    def test_flight_before_enrollment_is_rejected(self):
        staged = stage(raw(enrollment_date="20200101", last_flight_date="20191231"))
        assert any("before enrollment" in e for e in staged.errors)

    def test_short_flat_file_member_id_is_flagged(self):
        # Sample rows Nora (22345) and Jacob (2256) are shorter than the rest.
        staged = stage(raw(member_id="2256"))
        assert staged.is_valid
        assert staged.warnings == ["member_id shorter than 6 digits, possibly truncated: '2256'"]

    def test_unknown_tier_and_active_flag_are_warnings(self):
        staged = stage(raw(tier_code="BRZ", is_active="Y"))
        assert staged.is_valid
        assert any("tier_code" in w for w in staged.warnings)
        assert any("is_active" in w for w in staged.warnings)

    def test_implausible_age_is_a_warning(self):
        # 1901 passes the before-1900 rule, so this isolates the age warning.
        staged = stage(raw(dob="01011901"))
        assert staged.is_valid
        assert staged.warnings == ["age is implausible: 123"]

    def test_trims_and_uppercases_codes(self):
        staged = stage(raw(tier_code=" gld ", state="ca"))
        assert staged.tier_code == "GLD"
        assert staged.state == "CA"


class TestImplausibleDates:
    def test_dates_before_1900_are_rejected(self):
        staged = stage(raw(enrollment_date="18991231"))
        assert any(e.startswith("enrollment_date is before 1900") for e in staged.errors)

    def test_dob_before_1900_is_rejected(self):
        staged = stage(raw(dob="12311899"))
        assert any(e.startswith("dob is before 1900") for e in staged.errors)


def test_non_ascii_digits_are_not_a_post_code():
    assert any("post_code" in e for e in stage(raw(post_code="²")).errors)


class TestMemberType:
    def test_member_type_longer_than_one_char_is_rejected(self):
        # The target column is CHAR(1); "Corp" would fail the whole routing insert.
        staged = stage(raw(member_type="Corp"))
        assert any(e.startswith("member_type exceeds 1") for e in staged.errors)

    def test_unknown_member_type_is_a_warning(self):
        staged = stage(raw(member_type="X"))
        assert staged.is_valid
        assert any(w.startswith("member_type is not I or C") for w in staged.warnings)


@pytest.mark.parametrize(
    ("field", "limit"),
    [
        ("member_name", 255),
        ("member_id", 18),
        ("tier_code", 5),
        ("agent_name", 255),
        ("state", 5),
        ("post_code", 5),
        ("is_active", 1),
        ("member_type", 1),
    ],
)
def test_every_layout_length_is_enforced(field, limit):
    value = "1" * limit if field == "post_code" else "A" * limit
    assert stage(raw(**{field: value})).errors == []  # exactly at the limit is fine
    too_long = value + value[0]
    assert any(
        e.startswith(f"{field} exceeds {limit} characters")
        for e in stage(raw(**{field: too_long})).errors
    )


def test_as_of_before_dob_gives_a_warning_not_a_silent_negative_age():
    staged = stage(raw(), as_of=date(1980, 1, 1))
    assert any(w.startswith("as-of date is before the date of birth") for w in staged.warnings)
    assert staged.age is None


class TestNullTokensRespectNames:
    @pytest.mark.parametrize("name", ["Na", "NA", "None", "N/A"])
    def test_a_name_that_looks_like_a_null_token_is_kept(self, name):
        staged = stage(raw(member_name=name, agent_name=name))
        assert staged.is_valid, staged.errors
        assert (staged.member_name, staged.agent_name) == (name, name)

    def test_blank_and_literal_null_names_are_still_missing(self):
        assert "member_name is mandatory" in stage(raw(member_name="NULL")).errors
        assert "member_name is mandatory" in stage(raw(member_name="  ")).errors

    def test_coded_fields_still_treat_na_as_missing(self):
        staged = stage(raw(tier_code="NA", dob="n/a"))
        assert (staged.tier_code, staged.dob) == (None, None)
