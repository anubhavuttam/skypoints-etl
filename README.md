# SkyPoints ETL

Pipeline for the SkyPoints loyalty program (Incubyte Data Engineer assessment).
It lands the daily member feeds, validates and enriches them in staging, and
splits members into one table per country, with the latest record winning when
a member moves. A second flow flattens the partner-airline JSON redemption feed
and joins it back to member profiles.

The deliverables exist in two forms that implement the same rules:

| | What it is | Status |
|---|---|---|
| [`sql/snowflake/`](sql/snowflake) | The production design: DDL, loads, routing and checks for Snowflake | Written for Snowflake; **not executed against a Snowflake account** |
| [`src/skypoints/`](src/skypoints) | A runnable reference pipeline on DuckDB, with the same layers and routing SQL | 120 tests, 98% coverage, runs on a laptop |

The DuckDB version exists so the logic can be demonstrated and tested end to end
without a cloud account; the Snowflake files are what would be deployed.

## Quick start

```bash
python -m venv .venv
.venv/Scripts/activate            # Windows; use .venv/bin/activate elsewhere
pip install -e ".[dev]"

pytest                            # 120 tests
skypoints run data/sample --db out/skypoints.duckdb
```

Output on the sample data:

```
members:     14 staged, 13 valid, 1 rejected
    error   x1  enrollment_date                      <- Jonnathan, 2021-13-13
    warning x2  country code normalized              <- AU -> AUS, PHIL -> PHL
    warning x2  member_id shorter than 6 digits      <- 22345, 2256
routing:
    table_australia 3, table_canada 1, table_india 4, table_philippines 1, table_usa 4
redemptions: 2 valid, 0 rejected
```

Inspect the result with any DuckDB client, e.g.
`duckdb out/skypoints.duckdb "select * from v_member_redemption"`.

## Architecture

```
 source system                landing (raw)           staging                    core (targets)
 ─────────────                ─────────────           ───────                    ──────────────
 members_YYYYMMDD.txt ──┐
 country extracts ──────┼──▶  raw_member        ──▶  stg_member            ──▶  table_usa
 (AUS.xlsx, USA/IND.csv)│     (all VARCHAR,          typed, Age,                table_india
                        │      lineage cols)         Stale_Member,              table_australia ...
                        │     raw_reject             dq_errors[],               member_registry
                        │     (unparseable lines)    dq_warnings[]              (member_id → country)
 redemptions_YYYYMMDD.json ─▶ raw_redemption   ──▶  ───────────────────▶      redemption
                              (VARIANT)              LATERAL FLATTEN            v_member_redemption
```

Each layer has a single job:

1. **Landing** stores what arrived, as text, with file name, line number and load
   time. Nothing is typed or dropped, so any later decision can be replayed.
2. **Staging** types every value, derives `age` and `stale_member`, and runs
   record-level validations. Every row is kept. Failures go into `dq_errors` and
   the row is not routed. Issues that don't block loading go into `dq_warnings`.
3. **Core** holds only valid rows: one table per country, plus a registry that
   records each member's current country.

### Mapping to the deliverables

| # | Deliverable | Snowflake | Python / DuckDB |
|---|---|---|---|
| 1 | DDL: raw, staging, country targets | [`01_landing`](sql/snowflake/01_landing.sql), [`02_staging`](sql/snowflake/02_staging.sql), [`03_targets`](sql/snowflake/03_targets.sql) | [`warehouse.create_schema`](src/skypoints/warehouse.py) |
| 2 | Staging with Age and Stale_Member | [`02_staging`](sql/snowflake/02_staging.sql) | [`staging.py`](src/skypoints/staging.py) |
| 3 | Split per country, latest record wins | [`04_route_members`](sql/snowflake/04_route_members.sql) | [`warehouse.route_members`](src/skypoints/warehouse.py) |
| 4 | Flatten JSON, join to members | [`05_redemptions`](sql/snowflake/05_redemptions.sql) | [`redemptions.py`](src/skypoints/redemptions.py), `v_member_redemption` |
| 5 | Validations | [`02_staging`](sql/snowflake/02_staging.sql) (per row), [`06_validations`](sql/snowflake/06_validations.sql) (set level) | [`staging.py`](src/skypoints/staging.py), [`validation.py`](src/skypoints/validation.py) |

## Key design decisions

**Latest record wins, defined precisely.** Within a batch, one row per member is
kept, ordered by `feed_date`, then `last_flight_date`, then file, then line
(`QUALIFY ROW_NUMBER()`). Against data already loaded, the incoming row wins only
if its feed date is the same or newer. That way, an older file arriving late
cannot overwrite newer data. Winners are deleted from *every* country table and
inserted into the current one inside one transaction, so a member who moved from
India to the USA is only ever in `table_usa`. Tests cover moves, ties,
late-arriving files and reruns.

**A registry table instead of scanning all countries.** Working out which table
a member is currently in would otherwise mean scanning every country table on
every load. `member_registry` (one row per member, clustered on `member_id`)
turns that into one join. It also gives the redemption join a cheap path to the
member's current profile.

**Derivations are computed as of the feed date.** `age` and `stale_member` use
the feed date, not `CURRENT_DATE`. Reprocessing last month's file then gives the
same answer it gave last month.

**Nothing is dropped silently.** Landing keeps everything. Staging keeps invalid
rows with their reasons. Lines that can't even be split go to `raw_reject`.
Orphan redemptions (no member profile yet) are flagged, not lost. Reconciliation
views check that landed rows equal valid rows plus rejected rows.

**Idempotent reruns.** Reloading a file replaces that file's rows (DuckDB), or is
skipped by COPY load history (Snowflake). Redemptions `MERGE` on `txn_id`, which
also lets a transaction move from `PENDING` to `COMPLETED` in a later feed.

**New sources are config, not code.** Each feed is a `SourceSpec` in
[`sources.py`](src/skypoints/sources.py): a column mapping, per-column date
formats and constants. Country aliases live in a reference table
(`ref_country`).

### Scaling to billions of rows a day (Snowflake)

- **Ingestion:** Snowpipe auto-ingest from cloud storage, with files split into
  100–250 MB chunks so COPY runs in parallel. `ON_ERROR = CONTINUE` and
  `COPY_HISTORY` quarantine bad lines without blocking the file.
- **Incremental processing:** a stream on `raw_member` feeds staging, so each run
  only touches new rows. A task runs only when
  `SYSTEM$STREAM_HAS_DATA` is true.
- **Set-based SQL:** no row-by-row code. `INSERT ALL` writes every country table in
  one pass over the batch.
- **Storage:** landing and staging are `TRANSIENT` (they can be rebuilt from the
  stage, so they don't need Fail-safe). Targets are permanent. Clustering is on
  `member_id` for large country tables and the registry, and on `txn_date` for
  redemptions.
- **Compute:** a separate warehouse for ETL, sized per load. Readers use their own
  warehouse so loads don't slow down queries.
- **Feed format:** NDJSON is assumed for the redemption feed at volume, so files
  can be split. The reader also accepts a single document or an array.

## Data issues found in the sample data

| Issue | Where | Handling |
|---|---|---|
| Invalid date `2021-13-13` | AUS, Jonnathan's enrollment date | **Rejected** (mandatory field, unparseable) |
| Literal `NULL` text | AUS, Mike's date of birth | Treated as missing; DOB is optional, so the row loads with `age` NULL |
| Four date formats | `20101012`, `03051985`, `6152022`, `3/5/2022`, `2022-05-11` | Formats declared per source and column; nothing is guessed |
| Leading zero lost (`3051985`) | Staging table in the brief; USA dates | Compact dates are left-padded to 8 digits before parsing |
| Non-standard country codes | `AU` vs `AUS`, `PHIL` | Normalized to ISO alpha-3; warning recorded |
| Short member IDs | `22345`, `2256` (others have 6 digits) | Loaded with a "possibly truncated" warning |
| Header has no `Post_Code` | Flat-file header vs layout | Columns are mapped by header name; missing columns are NULL |
| Column names differ per country | `Unique ID` / `ID`, `Tier Type` / `TierCode` | Mapped to one canonical schema per source |
| Country-local IDs collide | AUS #1, USA #1 and IND #1 are three different people | Extract IDs are namespaced (`AUS-1`) |
| Names are not unique | "Mike" exists in AUS and USA | `member_id` is the key, not Member Name (see Assumptions) |
| Extra column | IND `Individual or Corporate` | Kept as `member_type` instead of being dropped |

## Validations

Every rule below is backed by tests.

| Level | Rule | Severity |
|---|---|---|
| File | Name matches `<name>_<YYYYMMDD>.<ext>`; header present and has the mandatory columns; exactly one header | File fails |
| Line | Correct field count; known record type; detail after header | Line → `raw_reject` |
| Record | `member_name`, `member_id`, `enrollment_date` present | Error |
| Record | Field lengths from the layout (e.g. `member_id` ≤ 18) | Error |
| Record | Dates parse; none after the feed date; last flight not before enrollment | Error |
| Record | Country present and known (needed for routing); post code numeric | Error |
| Record | Unknown tier, `is_active` not A/I, age > 120, short member ID, country alias | Warning |
| Set | `member_id` unique within a file | Warning (later line wins) |
| Set | Member in exactly one country table; registry agrees with tables; no duplicate `txn_id` | Blocking check |
| Redemption | `txn_id` present and unique; valid `txn_date`; non-negative integer miles; known status | Error |

## Assumptions

Each of these is a single change in one place if it turns out to be wrong.

- **The key is `member_id`, not Member Name.** The layout marks Member Name as the
  key column, but names repeat (two "Mike"s) and the redemption feed joins on
  `member_id`.
- **The flat-file date of birth is `MMDDYYYY`.** `03051985` is ambiguous. US-style
  matches the USA-heavy sample. This is set in `sources.py`.
- **A missing country rejects the row.** Country is optional in the layout, but a
  member without one cannot be routed to a country table.
- **Never flown means `stale_member` is NULL (unknown)**, not TRUE.
- **The country extracts carry no date of their own**, so they use the latest flat-file
  feed date, or `--extract-feed-date`.
- **The sample datasets were view-only on SharePoint**, so the files in
  `data/sample/extracts` were re-created cell for cell. See [`data/README.md`](data/README.md).

## Project layout

```
src/skypoints/
  dates.py        multi-format date parsing, null tokens, leading-zero repair
  countries.py    ISO alpha-3 normalization, Table_<Country> naming
  sources.py      per-source column mapping and date formats (config)
  flat_file.py    |H|/|D| pipe file reader, rejects malformed lines
  extracts.py     CSV/XLSX country extract reader
  staging.py      typing, Age, Stale_Member, record-level rules
  validation.py   set-level rules, run quality report
  redemptions.py  JSON / NDJSON redemption feed flattening
  warehouse.py    DuckDB schema, loads, latest-wins routing
  pipeline.py     orchestration and run report
  cli.py          `skypoints run`
sql/snowflake/    production DDL and SQL, 01–06
tests/            one test module per source module + end-to-end
```

## How AI was used

I used Claude Code (Anthropic) as a pair programmer throughout, working
test-first in small commits. You can follow the history with `git log`.

- **Where it sped things up:** scaffolding, first drafts of test cases and SQL
  boilerplate, and repetitive column lists.
- **What I decided and checked:**
  - The architecture.
  - The latest-wins rule, including the late-arriving file case.
  - The registry table.
  - Namespacing the colliding extract IDs.
  - Choosing `member_id` over Member Name as the key.
  - Computing derivations as of the feed date.
- **What review caught:** in the generated Snowflake SQL, a `CREATE TEMP TABLE`
  inside an explicit transaction (DDL auto-commits in Snowflake, which would
  have broken atomicity), a function used inside a `COPY` transformation that
  COPY doesn't support, and JSON-null checks that never fire without a cast. A
  test assertion with the wrong expected field count was caught because the test
  failed while the implementation was correct.
- **What I didn't take on trust:** every claim about the data comes from running
  the pipeline on the real sample files. The Snowflake SQL has not been run
  against an account, which is stated at the top of this file.
