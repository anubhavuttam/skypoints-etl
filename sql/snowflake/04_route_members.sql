-- =============================================================================
-- 04  Split members into country tables, latest record wins
-- Deliverable 3
--
-- Rules (same as src/skypoints/warehouse.py, which the test suite executes):
--   1. Only valid staged rows are candidates.
--   2. Within the batch, one row per member, latest RECEIVED wins: newest
--      feed_date, then later file (fixed-width <name>_<YYYYMMDD>[_<HHMMSS[TT]>]
--      names sort chronologically for same-day drops), then later line.
--      Last_Flight_Date is not a version marker: a correction with an older
--      flight date must still win.
--   3. Against what is loaded, the candidate wins only if its (feed_date,
--      source_file) is the same or newer than the registry's. A late-arriving
--      older file, including an earlier same-day drop, is skipped.
--   4. Winners are deleted from EVERY country table, then inserted into their
--      current one, so a member who moved IND -> USA ends up only in TABLE_USA.
--   All in one transaction: readers never see a member in zero or two tables.
-- =============================================================================

USE SCHEMA skypoints.core;

-- Build the batch first: DDL (CREATE TABLE) auto-commits in Snowflake, so it
-- must not sit inside the explicit transaction below.
CREATE OR REPLACE TEMPORARY TABLE incoming AS
WITH batch_winner AS (
    SELECT *
    FROM skypoints.staging.stg_member
    WHERE run_id = $run_id AND is_valid
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY member_id
        ORDER BY feed_date DESC, source_file DESC, record_no DESC
    ) = 1
)
SELECT w.*, r.country AS previous_country
FROM batch_winner w
LEFT JOIN member_registry r ON r.member_id = w.member_id
WHERE r.member_id IS NULL
   OR w.feed_date > r.feed_date
   OR (w.feed_date = r.feed_date AND w.source_file >= r.source_file);

BEGIN TRANSACTION;

-- 4a. Remove the old version / old location.
DELETE FROM table_usa         USING incoming i WHERE table_usa.member_id         = i.member_id;
DELETE FROM table_india       USING incoming i WHERE table_india.member_id       = i.member_id;
DELETE FROM table_australia   USING incoming i WHERE table_australia.member_id   = i.member_id;
DELETE FROM table_canada      USING incoming i WHERE table_canada.member_id      = i.member_id;
DELETE FROM table_philippines USING incoming i WHERE table_philippines.member_id = i.member_id;
DELETE FROM member_unroutable USING incoming i WHERE member_unroutable.member_id = i.member_id;

-- 4b. One pass over the batch writes every country table (multi-table insert).
INSERT ALL
    WHEN country = 'USA' THEN INTO table_usa
    WHEN country = 'IND' THEN INTO table_india
    WHEN country = 'AUS' THEN INTO table_australia
    WHEN country = 'CAN' THEN INTO table_canada
    WHEN country = 'PHL' THEN INTO table_philippines
    ELSE INTO member_unroutable        -- never drop a member; blocking in 06
SELECT member_id, member_name, enrollment_date, last_flight_date, tier_code, agent_name,
       state, country, post_code, dob, is_active, member_type, age, stale_member,
       source, source_file, record_no, feed_date, run_id, CURRENT_TIMESTAMP()
FROM incoming;

-- 4c. Keep the routing index current.
MERGE INTO member_registry r
USING incoming i ON r.member_id = i.member_id
WHEN MATCHED THEN UPDATE SET
    country = i.country, feed_date = i.feed_date, source_file = i.source_file,
    record_no = i.record_no, run_id = i.run_id, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (member_id, country, feed_date, source_file, record_no, run_id)
    VALUES (i.member_id, i.country, i.feed_date, i.source_file, i.record_no, i.run_id);

COMMIT;

-- Run metrics for the orchestrator / audit log.
SELECT
    COUNT(*)                                                         AS members_written,
    COUNT_IF(previous_country IS NOT NULL AND previous_country <> country) AS members_moved
FROM incoming;

-- Scheduling: wrap 02 + 04 in a stored procedure and run it from a task that
-- fires only when the landing stream has data:
--   CREATE TASK t_route_members WAREHOUSE = wh_etl SCHEDULE = '15 MINUTE'
--     WHEN SYSTEM$STREAM_HAS_DATA('SKYPOINTS.LANDING.RAW_MEMBER_NEW')
--   AS CALL skypoints.core.sp_stage_and_route();
