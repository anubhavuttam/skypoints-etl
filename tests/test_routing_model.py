"""Differential test: the SQL routing against a deliberately simple model.

The model is a plain dict of member_id -> latest record, written straight from
the rule in the README: within a run the latest received record per member wins
(feed_date, then file name, then line); against what is loaded it wins only if
its (feed_date, file) is the same or newer. Random histories exercise moves,
same-day drops, files arriving out of order, and reruns. After every run the
warehouse must equal the model and the invariants must hold.
"""

import random
from dataclasses import dataclass
from datetime import date, timedelta

import duckdb
import pytest

from skypoints.models import MEMBER_FIELDS, RawMember
from skypoints.staging import stage
from skypoints.warehouse import check_invariants, create_schema, load_members, route_members

COUNTRIES = ["IND", "USA", "AUS", "CAN", "PHL"]
TIERS = ["SLV", "GLD", "PLT"]
MEMBERS = [str(223450 + i) for i in range(6)]


@dataclass(frozen=True)
class Row:
    member_id: str
    country: str
    tier: str
    feed_date: date
    file: str
    record_no: int

    @property
    def version(self) -> tuple:
        return (self.feed_date, self.file, self.record_no)


def random_files(rng: random.Random) -> list[list[Row]]:
    files = []
    start = date(2024, 1, 15)
    for day in range(rng.randint(1, 4)):
        feed = start + timedelta(days=day)
        times = sorted(rng.sample(range(0, 24), rng.randint(1, 3)))
        for hour in times:
            name = f"members_{feed:%Y%m%d}_{hour:02d}0000.txt"
            rows = [
                Row(rng.choice(MEMBERS), rng.choice(COUNTRIES), rng.choice(TIERS), feed, name, line)
                for line in range(2, 2 + rng.randint(1, 5))
            ]
            files.append(rows)
    return files


def to_raw(row: Row) -> RawMember:
    values = dict.fromkeys(MEMBER_FIELDS)
    values.update(
        member_name=f"M{row.member_id}",
        member_id=row.member_id,
        enrollment_date="20101012",
        last_flight_date="20231201",
        tier_code=row.tier,
        country=row.country,
        dob="03051985",
        is_active="A",
    )
    return RawMember("flat_file", row.file, row.record_no, row.feed_date, values)


def apply_model(state: dict[str, Row], batch: list[Row]) -> None:
    winners: dict[str, Row] = {}
    for row in batch:
        if row.member_id not in winners or row.version > winners[row.member_id].version:
            winners[row.member_id] = row
    for member_id, row in winners.items():
        current = state.get(member_id)
        if current is None or (row.feed_date, row.file) >= (current.feed_date, current.file):
            state[member_id] = row


def warehouse_state(conn) -> dict[str, tuple]:
    rows = conn.execute("SELECT member_id, country, tier_code FROM v_member_current").fetchall()
    return {m: (c, t) for m, c, t in rows}


@pytest.mark.parametrize("seed", range(300))
def test_routing_matches_the_model(seed):
    rng = random.Random(seed)
    files = random_files(rng)
    # Runs: files arrive in random order, in random groups, some re-sent later.
    arrivals = files[:] + [rng.choice(files) for _ in range(rng.randint(0, 3))]
    rng.shuffle(arrivals)
    runs, i = [], 0
    while i < len(arrivals):
        size = rng.randint(1, 3)
        group = {f[0].file: f for f in arrivals[i : i + size]}  # a file once per run
        runs.append(list(group.values()))
        i += size

    conn = duckdb.connect(":memory:")
    create_schema(conn)
    model: dict[str, Row] = {}
    for n, run_files in enumerate(runs):
        batch = [row for f in run_files for row in f]
        raws = [to_raw(r) for r in batch]
        load_members(conn, f"r{n}", raws, [], [stage(r) for r in raws])
        route_members(conn, f"r{n}")
        apply_model(model, batch)

        expected = {m: (r.country, r.tier) for m, r in model.items()}
        assert warehouse_state(conn) == expected, f"seed {seed}, after run {n}"
        assert check_invariants(conn) == {}, f"seed {seed}, after run {n}"
    conn.close()
