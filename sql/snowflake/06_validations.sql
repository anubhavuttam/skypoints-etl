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

UNION ALL
SELECT 'report', 'same member_name under different member_ids', COUNT(*)
FROM (SELECT member_name FROM v_member_current GROUP BY 1 HAVING COUNT(DISTINCT member_id) > 1)

UNION ALL
SELECT 'report', 'orphan redemptions (no member profile)', COUNT(*)
FROM v_member_redemption WHERE orphan_redemption

UNION ALL
SELECT 'report', 'invalid redemptions (see dq_errors)', COUNT(*)
FROM redemption WHERE NOT is_valid;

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
