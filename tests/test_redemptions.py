import json
from datetime import date
from pathlib import Path

import pytest

from skypoints.redemptions import read_redemptions

SAMPLE = Path(__file__).parents[1] / "data" / "sample" / "redemptions_20240115.json"


def doc(member_id="223457", feed_date="20240115", redemptions=None):
    return {
        "member_id": member_id,
        "feed_date": feed_date,
        "redemptions": redemptions
        if redemptions is not None
        else [
            {
                "txn_id": "RX1",
                "txn_date": "20240110",
                "partner": "AeroLink",
                "miles_redeemed": 12000,
                "status": "COMPLETED",
            }
        ],
    }


def txn(**overrides):
    base = {
        "txn_id": "RX1",
        "txn_date": "20240110",
        "partner": "AeroLink",
        "miles_redeemed": 100,
        "status": "COMPLETED",
    }
    base.update(overrides)
    return base


class TestReadRedemptions:
    def test_flattens_sample_to_one_row_per_transaction(self):
        result = read_redemptions(SAMPLE)
        assert [r.txn_id for r in result.rows] == ["RX10091", "RX10092"]
        first = result.rows[0]
        assert first.member_id == "223457"
        assert first.feed_date == date(2024, 1, 15)
        assert first.txn_date == date(2024, 1, 10)
        assert first.partner == "AeroLink"
        assert first.miles_redeemed == 12000
        assert first.status == "COMPLETED"
        assert first.source_file == SAMPLE.name
        assert result.rows[1].status == "PENDING"
        assert all(r.is_valid for r in result.rows)

    def test_reads_newline_delimited_json(self, tmp_path):
        # At billions of records the feed is NDJSON: one member document per line.
        path = tmp_path / "redemptions_20240115.json"
        lines = [doc("1"), doc("2", redemptions=[txn(txn_id="RX2")])]
        path.write_text("\n".join(json.dumps(d) for d in lines), encoding="utf-8")
        assert [r.member_id for r in read_redemptions(path).rows] == ["1", "2"]

    def test_reads_json_array(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps([doc("1"), doc("2", redemptions=[txn(txn_id="RX2")])]))
        assert len(read_redemptions(path).rows) == 2

    def test_member_with_no_redemptions_yields_no_rows(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(redemptions=[])))
        assert read_redemptions(path).rows == []

    def test_malformed_document_is_rejected_not_fatal(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc("1")) + "\n{not json\n", encoding="utf-8")
        result = read_redemptions(path)
        assert len(result.rows) == 1
        assert len(result.rejects) == 1
        assert result.rejects[0].record_no == 2

    def test_document_without_member_id_is_rejected(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(member_id=None)))
        result = read_redemptions(path)
        assert result.rows == []
        assert "member_id" in result.rejects[0].reason

    def test_transaction_level_validations(self, tmp_path):
        path = tmp_path / "r.json"
        bad = [
            txn(txn_id=None),
            txn(txn_id="RX2", miles_redeemed=-5),
            txn(txn_id="RX3", miles_redeemed="lots"),
            txn(txn_id="RX4", status="UNKNOWN"),
            txn(txn_id="RX5", txn_date="20240230"),
            txn(txn_id="RX6", txn_date="20240120"),  # after feed date
        ]
        path.write_text(json.dumps(doc(redemptions=bad)))
        rows = {r.txn_id: r for r in read_redemptions(path).rows}
        assert any("txn_id" in e for e in rows[None].errors)
        assert any("miles_redeemed" in e for e in rows["RX2"].errors)
        assert any("miles_redeemed" in e for e in rows["RX3"].errors)
        assert any("status" in e for e in rows["RX4"].errors)
        assert any("txn_date" in e for e in rows["RX5"].errors)
        assert any("after the feed date" in e for e in rows["RX6"].errors)

    def test_duplicate_txn_id_is_flagged(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(redemptions=[txn(), txn()])))
        rows = read_redemptions(path).rows
        assert all(any("duplicate txn_id" in e for e in r.errors) for r in rows)


class TestMalformedShapes:
    """Shape errors must be quarantined, never crash the load."""

    def test_redemptions_not_a_list_rejects_the_document(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(redemptions={"txn_id": "X"})))
        result = read_redemptions(path)
        assert result.rows == []
        assert result.rejects[0].reason == "redemptions is not a list"

    def test_non_object_entry_is_rejected_and_siblings_kept(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(redemptions=["oops", txn(txn_id="RX9")])))
        result = read_redemptions(path)
        assert [r.txn_id for r in result.rows] == ["RX9"]
        assert result.rejects[0].reason.startswith("redemption entry is not an object")

    def test_top_level_scalar_is_rejected(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text('{"member_id": "1", "redemptions": []}\n42\n', encoding="utf-8")
        result = read_redemptions(path)
        assert result.rejects[0].reason == "document is not a JSON object"

    def test_missing_redemptions_key_yields_no_rows(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps({"member_id": "1", "feed_date": "20240115"}))
        result = read_redemptions(path)
        assert result.rows == [] and result.rejects == []


def test_miles_beyond_bigint_is_an_error_not_a_crash(tmp_path):
    path = tmp_path / "r.json"
    path.write_text(json.dumps(doc(redemptions=[txn(miles_redeemed=10**20)])))
    row = read_redemptions(path).rows[0]
    assert row.miles_redeemed is None
    assert any(e.startswith("miles_redeemed") for e in row.errors)


class TestReviewFindings:
    def test_missing_feed_date_is_an_error(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps({"member_id": "1", "redemptions": [txn()]}))
        row = read_redemptions(path).rows[0]
        assert "feed_date is mandatory" in row.errors

    @pytest.mark.parametrize("member_id", ["   ", True, {"a": 1}, [1], 1.5])
    def test_blank_or_non_scalar_member_id_rejects_the_document(self, tmp_path, member_id):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(member_id=member_id)))
        result = read_redemptions(path)
        assert result.rows == []
        assert result.rejects[0].reason == "member_id is missing"

    def test_integer_member_id_is_accepted(self, tmp_path):
        path = tmp_path / "r.json"
        path.write_text(json.dumps(doc(member_id=223457)))
        assert read_redemptions(path).rows[0].member_id == "223457"


@pytest.mark.parametrize("bad", [{"id": "RX9"}, ["RX9"]])
def test_non_scalar_txn_id_is_missing_not_stringified(tmp_path, bad):
    path = tmp_path / "r.json"
    path.write_text(json.dumps(doc(redemptions=[txn(txn_id=bad)])))
    row = read_redemptions(path).rows[0]
    assert row.txn_id is None
    assert "txn_id is mandatory" in row.errors


def test_boolean_txn_id_is_missing(tmp_path):
    path = tmp_path / "r.json"
    path.write_text(json.dumps(doc(redemptions=[txn(txn_id=True)])))
    assert "txn_id is mandatory" in read_redemptions(path).rows[0].errors
