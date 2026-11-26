-- =============================================================================
-- 06  Data validations (set-level checks and reconciliation)
-- Deliverable 5
--
-- Record-level rules (mandatory fields, lengths, date validity, country codes,
-- chronology) run during the staging load (02_staging.sql) and are stored per
-- row in dq_errors / dq_warnings. The checks below need the whole batch or the
-- target tables. Each returns one row per check with a failure count; the
-- orchestrator fails the run (or alerts) when a "blocking" check is non-zero.
-- =============================================================================

USE SCHEMA skypoints.core;

CREATE OR REPLACE VIEW v_dq_checks AS

-- Blocking: the routing invariants must hold.
SELECT 'blocking' AS severity, 'member in more than one country table' AS check_name,
       COUNT(*) AS failures
FROM (SELECT member_id FROM v_member_current GROUP BY member_id HAVING COUNT(*) > 1)

UNION ALL
SELECT 'blocking', 'duplicate member_id inside a country table', COUNT(*)
FROM (SELECT country, member_id FROM v_member_current GROUP BY 1, 2 HAVING COUNT(*) > 1)

UNION ALL
SELECT 'blocking', 'registry and country tables disagree', COUNT(*)
FROM member_registry g
FULL OUTER JOIN v_member_current m ON m.member_id = g.member_id
WHERE g.member_id IS NULL OR m.member_id IS NULL OR g.country <> m.country

UNION ALL
SELECT 'blocking', 'member in the wrong country table', COUNT(*)
FROM (
          SELECT country FROM table_usa         WHERE country <> 'USA'
UNION ALL SELECT country FROM table_india       WHERE country <> 'IND'
UNION ALL SELECT country FROM table_australia   WHERE country <> 'AUS'
UNION ALL SELECT country FROM table_canada      WHERE country <> 'CAN'
UNION ALL SELECT country FROM table_philippines WHERE country <> 'PHL'
)

UNION ALL
SELECT 'blocking', 'member routed to no country table (see member_unroutable)', COUNT(*)
FROM member_unroutable

UNION ALL
SELECT 'blocking', 'mandatory field null in target', COUNT(*)
FROM v_member_current
WHERE member_id IS NULL OR member_name IS NULL OR enrollment_date IS NULL

UNION ALL
SELECT 'blocking', 'duplicate txn_id', COUNT(*)
FROM (SELECT txn_id FROM redemption GROUP BY txn_id HAVING COUNT(*) > 1)

-- File-level: every landed file must have exactly one header record.
UNION ALL
SELECT 'blocking', 'file without exactly one header record', COUNT(*)
FROM (
    SELECT source_file
    FROM skypoints.landing.raw_member
    WHERE source = 'flat_file'
    GROUP BY source_file
    HAVING COUNT_IF(record_type = 'H') <> 1
)

UNION ALL
SELECT 'blocking', 'file name without a valid feed date', COUNT(DISTINCT source_file)
FROM skypoints.staging.stg_member
WHERE feed_date IS NULL

-- Files in the stage that match no pipe's naming pattern are never loaded.
UNION ALL
SELECT 'report', 'stage files off the naming spec (see landing.v_unexpected_files)', COUNT(*)
FROM skypoints.landing.v_unexpected_files

-- Lines COPY skipped (malformed CSV or JSON), both feeds, last 7 days.
UNION ALL
SELECT 'report', 'lines skipped by COPY (see landing.v_copy_errors)', COALESCE(SUM(error_count), 0)
FROM skypoints.landing.v_copy_errors

-- Reporting: issues of the kind visible in the sample data.
UNION ALL
SELECT 'report', 'rows rejected in staging (see dq_errors)', COUNT(*)
FROM skypoints.staging.stg_member WHERE NOT is_valid

UNION ALL
SELECT 'report', 'non-standard country code normalized (AU, PHIL)', COUNT(*)
FROM skypoints.staging.stg_member
WHERE ARRAY_CONTAINS('country code normalized'::VARIANT, dq_warnings)

UNION ALL
SELECT 'report', 'member_id looks truncated (22345, 2256)', COUNT(*)
FROM skypoints.staging.stg_member
WHERE ARRAY_CONTAINS('member_id shorter than 6 digits, possibly truncated'::VARIANT, dq_warnings)

-- Key-column uniqueness. The layout's key column is Member Name; member_id is
-- the routing key (names repeat: "Mike" in AUS and USA). Both are checked.
UNION ALL
SELECT 'report', 'key column member_name not unique', COUNT(*)
FROM (SELECT UPPER(TRIM(member_name)) FROM v_member_current
      GROUP BY 1 HAVING COUNT(DISTINCT member_id) > 1)

UNION ALL
SELECT 'report', 'duplicate member_id within a file', COUNT(*)
FROM (SELECT source_file, member_id FROM skypoints.staging.stg_member
      WHERE member_id IS NOT NULL GROUP BY 1, 2 HAVING COUNT(*) > 1)

-- Landing vs staging reconciliation: catches the defects in the brief's own
-- staging table (Agent_Name blanked on 4 of 5 rows; DOB losing its leading
-- zero). A value may only disappear in staging when a DQ error explains it.
UNION ALL
SELECT 'blocking', 'agent_name lost between landing and staging', COUNT(*)
FROM skypoints.landing.raw_member r
JOIN skypoints.staging.stg_member s
  ON s.source_file = r.source_file AND s.record_no = r.record_no
WHERE r.record_type = 'D' AND NULLIF(TRIM(r.agent_name), '') IS NOT NULL AND s.agent_name IS NULL

UNION ALL
SELECT 'blocking', 'member_name changed between landing and staging', COUNT(*)
FROM skypoints.landing.raw_member r
JOIN skypoints.staging.stg_member s
  ON s.source_file = r.source_file AND s.record_no = r.record_no
WHERE r.record_type = 'D' AND TRIM(r.member_name) <> s.member_name

UNION ALL
SELECT 'blocking', 'dob lost between landing and staging (not explained by a DQ error)', COUNT(*)
FROM skypoints.landing.raw_member r
JOIN skypoints.staging.stg_member s
  ON s.source_file = r.source_file AND s.record_no = r.record_no
WHERE r.record_type = 'D' AND r.dob IS NOT NULL AND s.dob IS NULL
  AND NOT ARRAY_CONTAINS('dob: invalid date'::VARIANT, s.dq_errors)

UNION ALL
SELECT 'blocking', 'detail row landed but missing from staging', COUNT(*)
FROM skypoints.landing.raw_member r
LEFT JOIN skypoints.staging.stg_member s
  ON s.source_file = r.source_file AND s.record_no = r.record_no
WHERE r.record_type = 'D' AND s.record_no IS NULL

UNION ALL
SELECT 'report', 'orphan redemptions (no member profile)', COUNT(*)
FROM v_member_redemption WHERE orphan_redemption

UNION ALL
SELECT 'report', 'invalid redemptions (see dq_errors)', COUNT(*)
FROM redemption WHERE NOT is_valid

-- Redemption documents the MERGE in 05 cannot use (shape errors).
UNION ALL
SELECT 'report', 'redemption document without member_id or with non-array redemptions', COUNT(*)
FROM skypoints.landing.raw_redemption
WHERE NOT (IS_VARCHAR(payload:member_id) OR IS_INTEGER(payload:member_id))
   OR NULLIF(TRIM(scalar_text(payload:member_id)), '') IS NULL
   OR (payload:redemptions IS NOT NULL AND NOT IS_ARRAY(payload:redemptions))

UNION ALL
SELECT 'report', 'redemption entry that is not an object, or has no txn_id', COUNT(*)
FROM skypoints.landing.raw_redemption r,
     LATERAL FLATTEN(input => r.payload:redemptions) f
WHERE IS_ARRAY(r.payload:redemptions)
  AND (NOT IS_OBJECT(f.value) OR scalar_text(f.value:txn_id) IS NULL);

-- Reconciliation for one run: every landed detail row is accounted for.
--   landed detail rows = staged rows = valid + rejected
--   valid = written + superseded in batch + skipped (late-arriving)
CREATE OR REPLACE VIEW v_run_reconciliation AS
SELECT
    s.run_id,
    COUNT(*)                     AS staged,
    COUNT_IF(s.is_valid)         AS valid,
    COUNT_IF(NOT s.is_valid)     AS rejected,
    COUNT(DISTINCT IFF(s.is_valid, s.member_id, NULL)) AS distinct_valid_members
FROM skypoints.staging.stg_member s
GROUP BY s.run_id;

-- Most common rejection reasons, for triage.
CREATE OR REPLACE VIEW v_dq_error_summary AS
SELECT feed_date, e.value::VARCHAR AS rule, COUNT(*) AS rows_failed
FROM skypoints.staging.stg_member s,
     LATERAL FLATTEN(input => s.dq_errors) e
GROUP BY 1, 2
ORDER BY feed_date DESC, rows_failed DESC;
