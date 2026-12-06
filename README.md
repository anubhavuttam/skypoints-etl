# SkyPoints ETL

Pipeline for the SkyPoints loyalty program (Incubyte Data Engineer assessment).
It lands the daily member feeds, validates and enriches them in staging, and
splits members into one table per country, with the latest record winning when
a member moves. A second flow flattens the partner-airline JSON redemption feed
and joins it back to member profiles.

The deliverables exist in two forms that implement the same rules:

| | What it is | Status |
|---|---|---|
| [`sql/snowflake/`](sql/snowflake) | The production design: DDL, loads, routing and checks for Snowflake | Written for Snowflake; run end to end on a Snowflake trial account with the sample files ([what that found](#running-it-on-a-snowflake-trial-account)) |
| [`src/skypoints/`](src/skypoints) | A runnable reference pipeline on DuckDB, with the same layers and routing SQL | 1,792 tests (incl. randomized), 98% coverage, runs on a laptop |

The DuckDB version exists so the logic can be demonstrated and tested end to end
without a cloud account; the Snowflake files are what would be deployed.
Snowflake ingests the two daily feeds the brief names (the member flat file and the
redemption JSON). The three country datasets (AUS/USA/IND) are read by the Python
pipeline only, through the same per-source config.

## Quick start

```bash
python -m venv .venv
.venv/Scripts/activate            # Windows; use .venv/bin/activate elsewhere
pip install -e ".[dev]"

pytest                            # 1,792 tests, ~4 minutes
skypoints run data/sample --db out/skypoints.duckdb
```

Output on the sample data:

```
members:     14 staged, 13 valid, 1 rejected
    error   x1  enrollment_date                      <- Jonnathan, 2021-13-13
    warning x2  country code normalized              <- AU -> AUS, PHIL -> PHL
    warning x2  member_id shorter than 6 digits      <- 22345, 2256
    warning x2  key column member_name not unique    <- Mike (AUS-1) and Mike (USA-3)
reconciliation (raw vs staging): OK, no values lost or changed
routing:
    table_australia 3, table_canada 1, table_india 4, table_philippines 1, table_usa 4
redemptions: 2 valid, 0 rejected
invariants: OK (one table per member, registry in sync, one version per txn)
```

Inspect the result without installing anything else:

```bash
skypoints query "select * from v_member_redemption" --db out/skypoints.duckdb
```

### Demo: a member moves country

[`data/demo/members_20240116_093000.txt`](data/demo/members_20240116_093000.txt)
is the next day's feed. In it, Ravi (223458) has moved from India to the USA, and
Elena has been upgraded to PLT.

```bash
skypoints run data/sample --db out/demo.duckdb    # day 1
skypoints run data/demo   --db out/demo.duckdb    # day 2 -> "moved 1"
skypoints query "select member_id, member_name, country, tier_code from v_member_current where member_id in ('223457','223458')" --db out/demo.duckdb
skypoints query "select count(*) from table_india where member_id = '223458'" --db out/demo.duckdb   # 0
```

Re-running either command changes nothing (idempotent). Running day 1 again
after day 2 leaves Ravi in the USA: the older feed is skipped as out-of-order.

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

**Latest record wins, defined precisely.** "Latest" means latest *received*.
Within a batch, one row per member is kept, ordered by `feed_date`, then file
name, then line (`QUALIFY ROW_NUMBER()`). File names are fixed-width
(`<name>_<YYYYMMDD>[_<HHMMSS[TT]>]`), so for several drops on the same day, name
order is time order. `Last_Flight_Date` is deliberately not part of the ordering:
it is a business attribute, and a correction with an older flight date must
still win. Against data already loaded, the incoming row wins only if its
`(feed_date, file)` is the same or newer. That way, an older file arriving late,
including an earlier drop from the same day, cannot overwrite newer data.
Winners are deleted from *every* country table and inserted into the current one
inside one transaction, so a member who moved from India to the USA is only ever
in `table_usa`. Tests cover moves, ties,
same-day drops, late-arriving files and reruns.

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
Orphan redemptions (no member profile yet) are flagged, not lost. A
reconciliation check compares landing with staging column by column on every
run. A value may only disappear in staging if a DQ error explains why. This is
the check that catches the defects in the brief's own staging table (see below).

**Idempotent reruns.** Reloading a file replaces that file's rows (DuckDB), or is
skipped by COPY load history (Snowflake). Redemptions are keyed on `txn_id`: a
later feed updates a transaction instead of adding a second copy (see the
redemption section).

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

### Running it on a Snowflake trial account

The SQL was first checked only statically (parsed with sqlglot, columns resolved
against the DDL). Afterwards I ran `01`–`06` on a Snowflake trial account with
the sample member file and redemption feed.

**Adaptations for the trial, not design changes:** an internal stage instead of
the S3 stage and storage integration; the two pipes' `COPY` statements run by
hand instead of Snowpipe auto-ingest; `$run_id` and `$source_file` set by hand
(an orchestrator's job). The country extracts are not loaded, as in production
(they are read by the Python pipeline only).

**Result:** 6 lines landed (header + 5 members), 5 staged as valid, 1 routed
into each of the five country tables. Both redemptions joined to their member
(not orphans). In `v_dq_checks`, every blocking check was 0. Three report checks
fired, each with 2 rows: AU/PHIL normalized and the short member_ids
22345/2256 (the same warnings the Python run gives), plus the two files left at
the stage root (issue 1 below).

**What running it found, and what changed:**

| # | What happened | Cause | Fix / lesson |
|---|---|---|---|
| 1 | `COPY` reported "0 files processed", with no error | The files were uploaded to the stage root, not `members/` and `redemptions/` | `COPY` does not fail when nothing matches. `v_unexpected_files` listed both files, which is why it exists. In production, alert when it is non-empty |
| 2 | Routing wrote 0 members | Staging was empty. Counting each layer (landing 6, stream 6, staging 0) showed the staging load hadn't run after the `COPY` | A stream only sees rows added after it is created, so it must exist before the first load (or use `SHOW_INITIAL_ROWS = TRUE`). Now commented in `02_staging.sql` |
| 3 | `05_redemptions.sql` failed: session variable `$SOURCE_FILE` does not exist | The script runs once per feed file and expects the orchestrator to set the file name; that wasn't documented | Documented in the `05` header, with why it runs per file |
| 4 | `v_dq_checks` failed: table `RAW_MEMBER` does not exist | `v_copy_errors` called `information_schema.copy_history` with unqualified names, which resolve against the querying session's schema, not the view's. It only worked from `skypoints.landing` | **Bug, fixed:** fully qualified in `01_landing.sql`. Static parsing can't catch name resolution like this; only a real account could |

Not yet exercised on Snowflake: Snowpipe auto-ingest, the scheduled task, and
the member-moves-country demo. The DuckDB tests cover that routing logic.

## Joining redemptions back to member profiles (deliverable 4)

- **Grain.** The JSON is one document per member, holding a `redemptions` array.
  `LATERAL FLATTEN` turns it into a `redemption` table with one row per
  transaction, keyed by `txn_id`. The document-level `member_id` and `feed_date`
  are repeated on each row. Members with an empty array produce no rows.
- **Join key.** `redemption.member_id` = the member's `member_id`. That is why
  `member_id`, not Member Name, is the business key (see Assumptions).
- **Path.** Join through `member_registry` (one row per member, clustered on
  `member_id`) to find the member's current country. Then join to that country's
  table, or to `v_member_current`, the union of all country tables. A query never
  has to scan every country table to find one member.
- **Left join, flag orphans.** The two feeds arrive independently, so a redemption
  can land before its member profile. `v_member_redemption` keeps it and sets
  `orphan_redemption = TRUE` instead of dropping it. The orphan count is a DQ
  report.
- **Only valid transactions.** Rows with `dq_errors` (negative miles, unknown
  status, `txn_date` after the feed date, a `txn_id` repeated in one file) stay in
  `redemption`, but the view excludes them. A transaction with no `txn_id` can't be
  keyed. DuckDB keeps it as an invalid row; Snowflake leaves it in
  `raw_redemption` and counts it in `06_validations`.
- **Status changes.** A later feed can move RX10092 from `PENDING` to `COMPLETED`.
  It counts once. The current state of a transaction is its latest *valid*
  version by `(feed_date, file)`. An older feed arriving late cannot revert
  `COMPLETED` to `PENDING`, and a broken update (say, negative miles) cannot erase
  a good record. In Snowflake this is a guarded `MERGE` on `txn_id`. In DuckDB it
  is `v_redemption_current` over the full version history. Tests cover all three
  cases.
- **Shape errors.** A document whose `redemptions` isn't an array, or an entry
  that isn't an object, is quarantined with a reason. Valid sibling entries
  still load.

On the sample data, both transactions (RX10091 and RX10092) join to Elena, a
member in the USA.

## Data issues found in the sample data

| Issue | Where | Handling |
|---|---|---|
| Invalid date `2021-13-13` | AUS, Jonnathan's enrollment date | **Rejected** (mandatory field, unparseable) |
| Literal `NULL` text | AUS, Mike's date of birth | Treated as missing; DOB is optional, so the row loads with `age` NULL |
| Four date formats | `YYYYMMDD` (20101012), `MMDDYYYY` (03051985), `M/D/YYYY` (3/5/2022), `YYYY-MM-DD` (2022-05-11) | Formats declared per source and column; nothing is guessed |
| Leading zero lost (`3051985`, `6152022`) | Staging table in the brief; USA dates | A 7-digit value in a month- or day-first format gets its zero back. Year-first values are never padded: `2010101` is truncated, not the year 201 |
| Non-standard country codes | `AU` vs `AUS`, `PHIL` | Normalized to ISO alpha-3; warning recorded |
| Short member IDs | `22345`, `2256` (others have 6 digits) | Loaded with a "possibly truncated" warning |
| `Agent_Name` lost in staging | Brief's staging table: blank for Ravi, Mateo, Nora and Jacob although the file says "Sam" | Landing-vs-staging reconciliation flags values lost or changed (a test reproduces this exact case) |
| Column misspelled in staging | Brief's staging table has `County` for Country | Staging DDL uses the layout's names; the check compares by column, so a mismatched mapping shows up as lost values |
| Post Code position | The layout puts Post Code at file position 9 (11 fields); the sample header has no Post_Code (10 fields) | Python maps by header name, so both shapes work. The Snowflake COPY follows the sample, and the layout shape needs its own mapping (see `01_landing.sql`) |
| Column names differ per country | `Unique ID` / `ID`, `Tier Type` / `TierCode` | Mapped to one canonical schema per source |
| Country-local IDs collide | AUS #1, USA #1 and IND #1 are three different people | Extract IDs are namespaced (`AUS-1`) |
| Layout key column is not unique | "Mike" exists in AUS and USA under different IDs | Key-column uniqueness check reports it; routing uses `member_id` (see Assumptions) |
| Extra column | IND `Individual or Corporate` | Kept as `member_type` instead of being dropped |

## Validations

Every rule below is backed by tests.

| Level | Rule | Severity |
|---|---|---|
| File | Name matches `<name>_<YYYYMMDD>[_<HHMMSS[TT]>].<ext>`; header readable, has the mandatory columns, no duplicate names, and no column the layout doesn't define (schema drift); file readable. A quarantined re-send never erases what its earlier good copy loaded. In Snowflake: header row must match the layout exactly (COPY is positional), and stage files off the naming spec are listed in `v_unexpected_files` | File quarantined in `raw_reject`; the rest of the run continues |
| Line | Valid UTF-8; correct field count (extract rows too: no extra non-blank cells, no short rows, no value under a blank header); known record type; detail after header; no second header | Line → `raw_reject` |
| Record | `member_name`, `member_id`, `enrollment_date` present | Error |
| Record | Field lengths from the layout (e.g. `member_id` ≤ 18), plus `member_type` ≤ 1. Every length the targets enforce is checked in staging, so one bad value can't fail a whole insert | Error |
| Record | Dates parse (compact dates exactly 8 digits); none before 1900 or after the feed date; last flight not before enrollment | Error |
| Record | Country present and known (needed for routing); post code numeric | Error |
| Record | Unknown tier, `is_active` not A/I, `member_type` not I/C, age > 120, short member ID, country alias | Warning |
| Set | Key column (Member Name, per the layout) unique among the run's valid rows; across all current members in Snowflake's `06` | Warning |
| Set | `member_id` unique within a file | Warning (later line wins) |
| Set | Landing vs staging: no row missing, no value lost without a DQ error, no value changed beyond trim/case | Reported every run; blocking in Snowflake |
| Set | Member in exactly one country table, and the right one; registry agrees with tables; one current version per `txn_id`; in Snowflake, nobody in `member_unroutable` | Checked after every run (`check_invariants`, shown in the report); blocking in Snowflake |
| Redemption | Document has a non-blank `member_id` (string or integer) and a valid `feed_date`; `txn_id` present (a scalar, not an object, array or boolean) and unique; valid `txn_date`, not after the feed date; non-negative integer miles; known status | Error (document-level problems reject the document) |

## Assumptions

Each of these is a single change in one place if it turns out to be wrong.

- **Routing uses `member_id`, not Member Name.** The layout marks Member Name as
  the key column, so its uniqueness is checked and reported. But names repeat
  (two "Mike"s), and the redemption feed identifies members by `member_id`, so
  that is the routing key and the targets' primary key.
- **Post Code is `VARCHAR(5)`, not `INT`.** This deviates from the layout on
  purpose. Postal codes are identifiers: an INT drops leading zeros (02134 becomes
  2134), the same defect the staging table shows for DOB. Digits-only is still
  enforced. Every other column follows the layout's type and length.
- **Unknown countries are quarantined, not auto-created.** "And so on for each
  country": until a country is configured, its members are rejected with a clear
  reason, so a typo can't create a new table.
  - In Python, adding a country is one entry in `COUNTRIES`. Tables, views,
    routing and checks are generated from it.
  - In Snowflake today, it means a `ref_country` row, a `CREATE TABLE ... LIKE`,
    and one line each in `04` (DELETE and INSERT ALL), the `v_member_current`
    union in `03`, and the wrong-table check in `06`. The next step would be a
    stored procedure that generates those from `ref_country`.
- **`Stale_Member` counts days since `Last_Flight_Date` up to the feed date.**
  Use `--as-of` to measure against another date, such as the load date.
- **The flat-file date of birth is `MMDDYYYY`.** `03051985` is ambiguous. US-style
  matches the USA-heavy sample. AUS text dates are read day-first
  (`DD/MM/YYYY`), the Australian convention; native Excel dates aren't affected.
  Both are set in `sources.py`.
- **An unknown column quarantines the file.** If a header or extract has a column
  the source config doesn't define, the file is rejected, naming the column. The
  alternative is dropping that column's data silently. Adding the column to
  `sources.py` accepts it.
- **Null tokens don't apply to names.** For coded and date fields, `NULL`, `NA`,
  `N/A` and `NONE` mean missing. For `member_name` and `agent_name`, only blank
  or `NULL` do, because "Na" is a real surname. Snowflake mirrors this: `NULL_IF`
  lists only the name-safe tokens, and the rest are nulled per column in staging.
- **Only extract columns that feed a mandatory field are required.** An extract
  may omit DOB or flight date, just as the flat file may omit Post_Code.
- **A missing country rejects the row.** Country is optional in the layout, but a
  member without one cannot be routed to a country table.
- **Never flown means `stale_member` is NULL (unknown)**, not TRUE.
- **The country extracts carry no date of their own**, so they use the latest flat-file
  feed date, or `--extract-feed-date`.
- **The sample datasets were view-only on SharePoint**, so the files in
  `data/sample/extracts` were re-created cell for cell. See [`data/README.md`](data/README.md).

## Staging columns vs the brief's staging table

The brief's intermediate table uses short names. The staging table keeps the
layout's names instead, so every column traces back to the design document:

| Brief's staging table | `stg_member` | Note |
|---|---|---|
| Name | `member_name` | |
| Mem_Id | `member_id` | |
| Enroll_Dt | `enrollment_date` | `DATE`, not text |
| Flight_Dt | `last_flight_date` | `DATE`, not text |
| TIER | `tier_code` | |
| Agent_Name | `agent_name` | Blank in the brief for 4 of 5 rows; reconciliation catches this |
| State | `state` | |
| County | `country` | Typo in the brief; normalized to ISO alpha-3 |
| DOB | `dob` | `DATE`, so `3051985` cannot happen |
| FLAG | `is_active` | |
| *(none)* | `post_code`, `member_type` | From the layout / IND extract |
| *(none)* | `age`, `stale_member` | Derived (deliverable 2) |
| *(none)* | `is_valid`, `dq_errors`, `dq_warnings`, lineage columns | DQ results and traceability |

**Where member data lives.** The brief says developers need to know where member
data is available. `member_registry` answers that for any `member_id` (current
country, plus the feed and line it came from), and `v_member_current` is the
union of all country tables.

## Project layout

```
src/skypoints/
  dates.py        multi-format date parsing, null tokens, leading-zero repair
  countries.py    ISO alpha-3 normalization, Table_<Country> naming
  sources.py      per-source column mapping and date formats (config)
  flat_file.py    |H|/|D| pipe file reader, rejects malformed lines
  extracts.py     CSV/XLSX country extract reader
  staging.py      typing, Age, Stale_Member, record-level rules
  validation.py   set-level rules (key columns, duplicates), run quality report
  redemptions.py  JSON / NDJSON redemption feed flattening
  warehouse.py    DuckDB schema, loads, latest-wins routing, raw-vs-staging reconciliation
  pipeline.py     orchestration and run report
  cli.py          `skypoints run`, `skypoints query`
sql/snowflake/    production DDL and SQL, 01–06
tests/            unit tests per module, warehouse SQL tests, end-to-end + CLI,
                  randomized differential tests and fuzzing, static checks of the Snowflake SQL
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
- **What a second, line-by-line pass over the brief caught:** the first version
  missed several requirements. It had no key-column uniqueness check on the
  layout's key (Member Name). It had no check for the defects in the brief's own
  staging table (Agent_Name blanked, a misspelled column). It rejected file names
  with the HHMMSSTT time part. And it had no written explanation of the
  redemption join. Each was fixed in its own commit.
- **What a third pass, re-reading the code against the layout, caught:** the
  leading-zero repair for dates was also applied to `YYYYMMDD` fields, so a
  truncated `2010101` loaded as the year 201. Python's `strptime` would also have
  read it as 2010-10-01. The Snowflake age formula disagreed with the Python one
  for 29 February birthdays. Both are fixed: the SQL age formula was checked
  against Python on edge cases through DuckDB, which counts year boundaries the
  same way Snowflake does.
- **What a fourth pass, reading every file top to bottom, caught:**
  - "Latest record" was ranked by last-flight date before the file. With two
    drops on the same day, which the HHMMSSTT file spec allows, a later
    correction could lose to the earlier file.
  - An earlier same-day drop arriving late could overwrite newer data.
  - A transaction updated from PENDING to COMPLETED was counted twice in DuckDB.
    In Snowflake, a late older feed could revert it.
  - Malformed JSON shapes crashed the reader.

  Each was reproduced first, then fixed with tests in both Python and SQL.
- **What a fifth pass, reading the remaining files and every SQL file in full,
  caught:** single bad inputs could stop everything.
  - A `member_type` longer than the target's `CHAR(1)` passed staging. In
    Snowflake, that one value would fail the whole routing insert. DuckDB ignores
    `VARCHAR(n)` lengths, so no test noticed; its targets now have `CHECK`
    constraints.
  - One bad file name, missing header column or non-UTF-8 byte aborted the
    whole run.
  - A huge `miles_redeemed` crashed the load.
  - Snowflake staging's `NUMBER(3)` age column would overflow on a
    year-0001 date of birth, failing the load.
- **What a sixth pass, checking every README claim against the code, caught:**
  - "Every rule is backed by tests" was not true for the routing invariants,
    which existed only as Snowflake SQL. They now run after every pipeline run.
  - The demo commands needed the DuckDB command-line tool, which `pip` doesn't
    install. `skypoints query` replaces it. Running the README commands
    word for word in a fresh clone then found that its first version crashed
    on Windows when output was piped. It printed box-drawing characters that
    cp1252 can't encode, and pytest had captured UTF-8, so no test noticed. It
    now prints plain ASCII, with a test that reproduces the cp1252 case.
  - "Adding a country is one row" overstated the Snowflake side.
  - The padding note was stale.
  - Several tests asserted too loosely; for example, a year check that would
    pass on a wrong month.
- **What a final pass, testing the environment rather than the code, caught:**
  `pyproject.toml` promised `duckdb>=1.1`, but on duckdb 1.1.0 four routing
  tests failed. Before 1.2, DuckDB rejects deleting and re-inserting the same
  primary key within one transaction, which is how updates and moves were
  written. Routing now deletes a member only from countries they left, and
  upserts into their current one. The suite passes on duckdb 1.1.0, 1.2.0 and
  2.0.1. CI now runs Python 3.11–3.13, plus a job pinned to the minimum
  versions.
- **What iterating with new methods until nothing was found caught:**
  - **Round 1:** parsed the Snowflake SQL with sqlglot and resolved every
    column against the DDL (no errors). Compared routing to a plain model over
    300 random histories, and mutation-checked that model. Fuzzed the readers;
    the fuzzer found that an undecodable header line produced one misleading
    reject per row instead of failing the file.
  - **Round 2:** invalid rows in the random histories, a random model of
    redemption versions, and random input directories. These found that a run
    with only the redemption feed crashed: duckdb 2.x rejects an empty
    `executemany`.
  - **Round 3:** a structured code review found nine more:
    - a NULL `member_id` would fail the whole Snowflake `MERGE`
    - `NULL_IF` didn't match Python's null tokens
    - extracts with no readable members file aborted the run
    - unknown columns were dropped silently
    - redemption `feed_date` wasn't mandatory
    - blank `member_id`s were accepted
    - plus three minor issues

  - **Rounds 4–9** repeated the review on the fixed code each time. They found
    6, 3, 2, 2 and 1 more issues, among them:
    - a member named "Na" was rejected as nameless
    - Snowflake never checked header names, though its `COPY` maps by position
    - duplicate header columns overwrote data silently
    - a duplicated header doubled every staged row
    - a JSON object where a scalar belongs failed the whole `MERGE`
    - extract rows with the wrong number of cells loaded silently
    - re-sending a corrupt file erased what its earlier copy had loaded
    - a country without a target table made members vanish in Snowflake
  - **Round 10's review found nothing.** A final wide run of the randomized tests
    passed too: tens of thousands of fresh cases over the rounds, with no failure
    after round 2.
  - **How the reviews were run, honestly:** with Claude Code's review skill, as
    structured passes (line by line, removed behaviour, cross-file tracing) in
    the same session that wrote the code. They are not an independent reviewer.
  - **A process lesson:** a few scripted edits lost backslashes on the way to the
    file. One such slip (a regex `\\.` that became `\.`, which Snowflake reads as
    "any character", in the SQL) was only caught
    by looking for exactly that, and a static test now guards it.

  The SQL checks, the model tests and the fuzzers are now part of the suite.
- **What I didn't take on trust:** every claim about the data comes from running
  the pipeline on the real sample files. The Snowflake SQL was later run on a
  trial account; what that found is in
  [Running it on a Snowflake trial account](#running-it-on-a-snowflake-trial-account).
