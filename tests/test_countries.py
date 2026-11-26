import pytest

from skypoints.countries import UnknownCountry, normalize_country, target_table_for


class TestNormalizeCountry:
    @pytest.mark.parametrize(
        ("raw", "iso3"),
        [
            ("USA", "USA"),
            ("US", "USA"),
            ("IND", "IND"),
            ("IN", "IND"),
            ("AU", "AUS"),  # flat-file sample uses AU ...
            ("AUS", "AUS"),  # ... the dataset file is named AUS
            ("CAN", "CAN"),
            ("PHIL", "PHL"),  # non-standard code in the sample
            ("PH", "PHL"),
            (" ind ", "IND"),
        ],
    )
    def test_maps_aliases_to_iso3(self, raw, iso3):
        assert normalize_country(raw) == iso3

    @pytest.mark.parametrize("raw", ["", None, "XX", "Atlantis"])
    def test_unknown_codes_raise(self, raw):
        with pytest.raises(UnknownCountry):
            normalize_country(raw)


class TestTargetTable:
    def test_table_name_follows_brief_convention(self):
        assert target_table_for("IND") == "table_india"
        assert target_table_for("USA") == "table_usa"
        assert target_table_for("AUS") == "table_australia"
        assert target_table_for("PHL") == "table_philippines"

    def test_rejects_non_normalized_code(self):
        with pytest.raises(UnknownCountry):
            target_table_for("AU")
