"""Round-2 differential tests: wider random histories than test_routing_model.

* Member routing with invalid rows mixed in: they must never reach a target,
  even when they are the "latest" record for a member.
* Redemption versions: after random feeds (status changes, invalid updates,
  late files, re-sent files) v_member_redemption must equal a plain model of
  "latest valid version per txn_id by (feed_date, file, line)".
* Whole pipeline: random input directories with good and broken files never
  crash run(), and the invariants always hold.
"""

import json
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.pipeline import run as run_pipeline
from skypoints.redemptions import read_redemptions
from skypoints.staging import stage
from skypoints.warehouse import (
    check_invariants,
    create_schema,
    load_members,
    load_redemptions,
    route_members,
)

SAMPLE = Path(__file__).parents[1] / "data" / "sample"
COUNTRIES = ["IND", "USA", "AUS"]
MEMBERS = [str(223450 + i) for i in range(5)]


@pytest.mark.parametrize("seed", range(300, 500))
def test_invalid_rows_never_route_even_when_latest(seed):
    rng = random.Random(seed)
    conn = duckdb.connect(":memory:")
    create_schema(conn)
    model: dict[str, tuple] = {}  # member -> (version, country)
    for n in range(rng.randint(1, 5)):
        feed = date(2024, 1, 15) + timedelta(days=rng.randint(0, 3))
        file = f"members_{feed:%Y%m%d}_{rng.randint(0, 23):02d}0000.txt"
        raws, batch = [], []
        for line in range(2, 2 + rng.randint(1, 6)):
            member, country = rng.choice(MEMBERS), rng.choice(COUNTRIES)
            valid = rng.random() < 0.7
            values = dict.fromkeys(MEMBER_FIELDS)
            values.update(
                member_name=f"M{member}",
                member_id=member,
                enrollment_date="20101012" if valid else rng.choice(["20101312", None, "x"]),
                country=country,
            )
            raws.append(RawMember("flat_file", file, line, feed, values))
            if valid:
                batch.append(((feed, file, line), member, country))
        load_members(conn, f"r{n}", raws, [], [stage(r) for r in raws])
        route_members(conn, f"r{n}")

        winners: dict[str, tuple] = {}
        for version, member, country in batch:
            if member not in winners or version > winners[member][0]:
                winners[member] = (version, country)
        for member, (version, country) in winners.items():
            if member not in model or version[:2] >= model[member][0][:2]:
                model[member] = (version, country)

        got = dict(conn.execute("SELECT member_id, country FROM v_member_current").fetchall())
        assert got == {m: c for m, (_, c) in model.items()}, f"seed {seed} run {n}"
        assert check_invariants(conn) == {}
    conn.close()


@pytest.mark.parametrize("seed", range(200))
def test_redemption_versions_match_the_model(seed, tmp_path):
    rng = random.Random(seed)
    conn = duckdb.connect(":memory:")
    create_schema(conn)
    feeds = []
    for day in range(rng.randint(1, 4)):
        feed = date(2024, 1, 15) + timedelta(days=day)
        txns = [
            {
                "txn_id": f"RX{rng.randint(1, 4)}",
                "txn_date": "20240110",
                "partner": "AeroLink",
                "miles_redeemed": rng.choice([100, 200, -1]),  # -1 makes a version invalid
                "status": rng.choice(["PENDING", "COMPLETED", "BOGUS"]),
            }
            for _ in range(rng.randint(1, 4))
        ]
        doc = {"member_id": "223457", "feed_date": f"{feed:%Y%m%d}", "redemptions": txns}
        path = tmp_path / f"redemptions_{feed:%Y%m%d}.json"
        path.write_text(json.dumps(doc), encoding="utf-8")
        feeds.append(path)
    arrivals = feeds + [rng.choice(feeds) for _ in range(rng.randint(0, 2))]
    rng.shuffle(arrivals)

    model: dict[str, tuple] = {}  # txn_id -> (version, status, miles), valid only
    loaded: dict[str, list] = {}
    for n, path in enumerate(arrivals):
        result = read_redemptions(path)
        load_redemptions(conn, f"r{n}", result.rows, result.rejects)
        loaded[path.name] = result.rows  # a re-sent file replaces its own rows
        model = {}
        for rows in loaded.values():
            for r in rows:
                if not r.is_valid:
                    continue
                version = (r.feed_date, r.source_file, r.record_no)
                if r.txn_id not in model or version > model[r.txn_id][0]:
                    model[r.txn_id] = (version, r.status, r.miles_redeemed)
        got = conn.execute(
            "SELECT txn_id, status, miles_redeemed FROM v_member_redemption"
        ).fetchall()
        assert sorted(got) == sorted((t, s, m) for t, (_, s, m) in model.items()), f"seed {seed}"
        assert check_invariants(conn) == {}
    conn.close()


@pytest.mark.parametrize("seed", range(60))
def test_pipeline_survives_random_input_directories(seed, tmp_path):
    rng = random.Random(seed)
    if rng.random() < 0.8:
        shutil.copy(SAMPLE / "members_20240115.txt", tmp_path)
    if rng.random() < 0.6:
        shutil.copytree(SAMPLE / "extracts", tmp_path / "extracts")
    if rng.random() < 0.6:
        shutil.copy(SAMPLE / "redemptions_20240115.json", tmp_path)
    broken = {
        "members_latest.txt": b"|H|Member_Name\n",
        "members_20240116.txt": b"|H|Member_Name|Member_Id\n|D|x|1\n",
        "members_20240117.txt": b"\xff\xfe garbage",
        "redemptions_20240116.json": b"{not json",
        "redemptions_20240117.json": b"\xff",
    }
    for name in rng.sample(list(broken), rng.randint(0, len(broken))):
        (tmp_path / name).write_bytes(broken[name])
    if (tmp_path / "extracts").exists() and rng.random() < 0.3:
        (tmp_path / "extracts" / "USA.csv").write_text("wrong,header\n1,2\n", encoding="utf-8")

    has_flat_file = any(p.name == "members_20240115.txt" for p in tmp_path.glob("members_*.txt"))
    conn = duckdb.connect(":memory:")
    if (tmp_path / "extracts").exists() and not has_flat_file:
        # Extracts carry no date of their own: without a readable members_ file
        # the run must say so clearly rather than guess.
        try:
            run_pipeline(conn, tmp_path)
        except ValueError as exc:
            assert "extract" in str(exc)
            return
    report = run_pipeline(conn, tmp_path)
    assert report.invariant_violations == {}
    assert report.reconciliation == []
    conn.close()
