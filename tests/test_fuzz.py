"""Fuzz the readers and staging with random, mostly malformed input.

Contract under test: nothing crashes. Every input either becomes a record or a
reject with a reason, and every staged row is either valid or carries errors.
Seeded, so any failure is reproducible.
"""

import json
import random
import string
from datetime import date

import pytest

from skypoints.dates import InvalidDate, parse_date
from skypoints.flat_file import read_flat_file
from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.redemptions import read_redemptions
from skypoints.sources import SOURCES
from skypoints.staging import stage

HEADER = (
    "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name"
    "|State|Country|DOB|Is_Active"
)
FORMATS = ["%Y%m%d", "%m%d%Y", "%d%m%Y", "%m/%d/%Y", "%Y-%m-%d"]
ALPHABET = string.ascii_letters + string.digits + " |/-.:_\t\"'\\é²ॠ\u200b\ufeff"


def junk(rng: random.Random, n: int = 12) -> str:
    return "".join(rng.choice(ALPHABET) for _ in range(rng.randint(0, n)))


def field_value(rng: random.Random) -> str:
    return rng.choice(
        [
            junk(rng),
            str(rng.randint(-10, 10**12)),
            "NULL",
            "",
            "20101012",
            "03051985",
            "2021-13-13",
            "3/5/2022",
            "A" * rng.randint(250, 300),
            "USA",
            "AU",
            "PHIL",
            "XX",
        ]
    )


@pytest.mark.parametrize("seed", range(200))
def test_parse_date_returns_a_date_none_or_invalid_date(seed):
    rng = random.Random(seed)
    for _ in range(50):
        value = rng.choice([field_value(rng), rng.randint(-(10**9), 10**9), 3.5, None])
        formats = rng.sample(FORMATS, rng.randint(1, len(FORMATS)))
        try:
            result = parse_date(value, formats)
        except InvalidDate:
            continue
        assert result is None or isinstance(result, date)


@pytest.mark.parametrize("seed", range(200))
def test_flat_file_never_crashes_and_accounts_for_every_line(seed, tmp_path):
    rng = random.Random(seed)
    lines = [HEADER]
    for _ in range(rng.randint(0, 15)):
        kind = rng.random()
        if kind < 0.6:
            lines.append("|D|" + "|".join(field_value(rng) for _ in range(10)))
        elif kind < 0.8:
            lines.append("|D|" + "|".join(field_value(rng) for _ in range(rng.randint(0, 14))))
        else:
            lines.append(junk(rng, 40))
    path = tmp_path / "members_20240115.txt"
    data = "\n".join(lines).encode("utf-8")
    if rng.random() < 0.2:  # sprinkle an invalid UTF-8 byte into a random line
        pos = rng.randint(len(HEADER) + 1, max(len(HEADER) + 1, len(data)))
        data = data[:pos] + b"\xff" + data[pos:]
    path.write_bytes(data)

    try:
        result = read_flat_file(path)
    except ValueError as exc:
        # The only file-level failure possible here: the corruption hit the header.
        assert "header is not valid UTF-8" in str(exc)
        assert b"\xff" in data.split(b"\n")[0]
        return
    non_blank = sum(1 for line in data.split(b"\n")[1:] if line.strip())
    assert len(result.records) + len(result.rejects) == non_blank
    assert all(r.reason for r in result.rejects)

    for record in result.records:
        staged = stage(record)
        assert staged.is_valid == (staged.errors == [])
        if staged.is_valid:  # anything valid must fit the target columns
            assert staged.member_id and staged.member_name and staged.enrollment_date
            assert staged.country is not None and len(staged.member_id) <= 18


@pytest.mark.parametrize("seed", range(200))
def test_staging_never_crashes_on_any_source(seed):
    rng = random.Random(seed)
    for _ in range(30):
        source = rng.choice(list(SOURCES))
        values = {f: rng.choice([field_value(rng), None]) for f in MEMBER_FIELDS}
        staged = stage(RawMember(source, "f.txt", 2, date(2024, 1, 15), values))
        assert staged.is_valid == (staged.errors == [])


def random_json_value(rng: random.Random, depth: int = 0):
    choices = [None, True, 1, -1, 10**20, 1.5, "x", junk(rng), "20240110"]
    if depth < 2:
        choices += [[random_json_value(rng, depth + 1)], {"k": random_json_value(rng, depth + 1)}]
    return rng.choice(choices)


@pytest.mark.parametrize("seed", range(200))
def test_redemption_reader_never_crashes(seed, tmp_path):
    rng = random.Random(seed)
    docs = []
    for _ in range(rng.randint(0, 6)):
        if rng.random() < 0.15:
            docs.append(junk(rng, 30))  # not JSON at all
            continue
        txns = []
        for _ in range(rng.randint(0, 4)):
            txn = {
                k: rng.choice([random_json_value(rng), v])
                for k, v in {
                    "txn_id": f"RX{rng.randint(1, 5)}",
                    "txn_date": "20240110",
                    "partner": "AeroLink",
                    "miles_redeemed": rng.randint(0, 9999),
                    "status": "COMPLETED",
                }.items()
            }
            txns.append(txn if rng.random() < 0.9 else random_json_value(rng))
        doc = {
            "member_id": rng.choice(["223457", random_json_value(rng)]),
            "feed_date": rng.choice(["20240115", random_json_value(rng)]),
            "redemptions": txns if rng.random() < 0.9 else random_json_value(rng),
        }
        docs.append(json.dumps(doc))
    path = tmp_path / "redemptions_20240115.json"
    path.write_text("\n".join(docs), encoding="utf-8")

    result = read_redemptions(path)
    assert all(r.reason for r in result.rejects)
    for row in result.rows:
        assert row.is_valid == (row.errors == [])
        if row.is_valid:
            assert row.txn_id and isinstance(row.miles_redeemed, int) and row.miles_redeemed >= 0
