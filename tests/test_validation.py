from datetime import date

from skypoints.models import StagedMember
from skypoints.validation import flag_duplicate_keys, flag_key_column_duplicates, summarize


def staged(
    member_id: str, source_file: str = "members_20240115.txt", record_no: int = 2, **kw
) -> StagedMember:
    base = dict(
        source="flat_file",
        source_file=source_file,
        record_no=record_no,
        feed_date=date(2024, 1, 15),
        member_id=member_id,
        member_name="X",
        enrollment_date=date(2020, 1, 1),
        last_flight_date=None,
        tier_code="GLD",
        agent_name=None,
        state=None,
        country="USA",
        post_code=None,
        dob=None,
        is_active="A",
        member_type=None,
        age=None,
        stale_member=None,
    )
    base.update(kw)
    return StagedMember(**base)


class TestDuplicateKeys:
    def test_duplicate_member_id_in_one_file_is_flagged(self):
        rows = [staged("1", record_no=2), staged("1", record_no=3), staged("2", record_no=4)]
        flag_duplicate_keys(rows)
        assert any("duplicate member_id" in w for w in rows[0].warnings)
        assert any("duplicate member_id" in w for w in rows[1].warnings)
        assert rows[2].warnings == []

    def test_same_member_in_different_feeds_is_not_a_duplicate(self):
        # That is a legitimate update; latest-record-wins resolves it.
        rows = [
            staged("1", source_file="members_20240115.txt"),
            staged("1", source_file="members_20240116.txt"),
        ]
        flag_duplicate_keys(rows)
        assert all(r.warnings == [] for r in rows)

    def test_ignores_rows_without_id(self):
        rows = [staged(None), staged(None)]
        flag_duplicate_keys(rows)
        assert all(r.warnings == [] for r in rows)


class TestSummarize:
    def test_counts_valid_rejected_and_reasons(self):
        good = staged("1")
        bad = staged("2", errors=["member_name is mandatory"])
        worse = staged("3", errors=["member_name is mandatory", "dob: bad"])
        report = summarize([good, bad, worse])
        assert report.total == 3
        assert report.valid == 1
        assert report.rejected == 2
        assert report.error_counts["member_name is mandatory"] == 2


class TestKeyColumnUniqueness:
    """The layout marks Member Name as the key column; deliverable 5 asks for its uniqueness."""

    def test_same_name_different_ids_is_flagged(self):
        # AUS-1 "Mike" and USA-3 "Mike" in the sample extracts.
        rows = [staged("AUS-1", member_name="Mike"), staged("USA-3", member_name=" mike ")]
        flag_key_column_duplicates(rows)
        assert all(
            any(w.startswith("key column member_name not unique") for w in r.warnings) for r in rows
        )

    def test_same_name_same_id_is_not_flagged(self):
        # One member appearing in two feeds is an update, not a key violation.
        rows = [
            staged("1", member_name="Ravi", source_file="members_20240115.txt"),
            staged("1", member_name="Ravi", source_file="members_20240116.txt"),
        ]
        flag_key_column_duplicates(rows)
        assert all(r.warnings == [] for r in rows)

    def test_unique_names_pass(self):
        rows = [staged("1", member_name="Elena"), staged("2", member_name="Ravi")]
        flag_key_column_duplicates(rows)
        assert all(r.warnings == [] for r in rows)


def test_invalid_rows_do_not_count_for_key_column_uniqueness():
    rows = [
        staged("1", member_name="Mike"),
        staged("2", member_name="Mike", errors=["enrollment_date is mandatory"]),
    ]
    flag_key_column_duplicates(rows)
    assert rows[0].warnings == []


def test_invalid_rows_do_not_count_as_duplicate_member_ids():
    rows = [staged("1", record_no=2, errors=["enrollment_date: bad"]), staged("1", record_no=3)]
    flag_duplicate_keys(rows)
    assert rows[1].warnings == []
