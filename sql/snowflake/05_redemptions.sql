-- =============================================================================
-- 05  Redemption feed: flatten JSON, join back to members
-- Deliverable 4
--
-- Grain: one row per redemption transaction (txn_id). The member document's
-- fields (member_id, feed_date) are repeated on each of its transactions.
-- LATERAL FLATTEN explodes the redemptions array; OUTER => FALSE drops members
-- with no redemptions that day (there is nothing to record).
-- MERGE on txn_id makes reloading a file idempotent, and lets a later feed move
-- a transaction from PENDING to COMPLETED without counting it twice. The MERGE
-- is guarded: only a VALID version from the same or a NEWER (feed_date, file)
-- overwrites, so an older feed arriving late cannot revert COMPLETED to
-- PENDING and a broken update cannot erase a good record. (Same result as
-- v_redemption_current in src/skypoints/warehouse.py, which the tests execute.)
-- A txn_id repeated inside one file is ambiguous: it is flagged invalid.
-- Documents whose "redemptions" is not an array are skipped here and counted
-- in 06_validations.
--
-- Runs once per feed file: $source_file (the file name as COPY stored it in
-- raw_redemption.source_file) is set by the orchestrator (task / Airflow).
-- Per file because "txn_id repeated inside one file" is only meaningful within
-- one feed; the same txn_id in a later feed is a normal status update.
-- =============================================================================

USE SCHEMA skypoints.core;

-- Unbounded types on purpose: invalid versions are stored with their dq_errors,
-- so a junk status or an over-long member_id must not make the MERGE fail.
CREATE TABLE IF NOT EXISTS redemption (
    txn_id          VARCHAR      NOT NULL,
    member_id       VARCHAR      NOT NULL,
    txn_date        DATE,
    partner         VARCHAR,
    miles_redeemed  NUMBER(38),
    status          VARCHAR,
    feed_date       DATE,
    source_file     VARCHAR      NOT NULL,
    record_no       NUMBER       NOT NULL,
    is_valid        BOOLEAN      NOT NULL,
    dq_errors       ARRAY,
    updated_at      TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_redemption PRIMARY KEY (txn_id)
)
CLUSTER BY (txn_date);

-- VARIANT::VARCHAR raises on an object or array, and one such value would fail
-- the whole MERGE. Every JSON field is read through this: scalars become text,
-- objects/arrays become NULL (and then fail the relevant DQ rule).
CREATE OR REPLACE FUNCTION scalar_text(v VARIANT)
  RETURNS VARCHAR
  AS 'IFF(IS_OBJECT(v) OR IS_ARRAY(v) OR IS_BOOLEAN(v), NULL, v::VARCHAR)';

MERGE INTO redemption t
USING (
    WITH flat AS (
        SELECT
            f.value                                                   AS txn,
            scalar_text(f.value:txn_id)                               AS txn_id,
            scalar_text(r.payload:member_id)                          AS member_id,
            TRY_TO_DATE(scalar_text(f.value:txn_date), 'YYYYMMDD')    AS txn_date,
            scalar_text(f.value:partner)                              AS partner,
            TRY_TO_NUMBER(scalar_text(f.value:miles_redeemed))        AS miles_redeemed,
            UPPER(scalar_text(f.value:status))                        AS status,
            TRY_TO_DATE(scalar_text(r.payload:feed_date), 'YYYYMMDD') AS feed_date,
            r.source_file,
            r.record_no,
            COUNT(*) OVER (PARTITION BY scalar_text(f.value:txn_id))  AS copies_in_file
        FROM skypoints.landing.raw_redemption r,
             LATERAL FLATTEN(input => r.payload:redemptions) f
        WHERE r.source_file = $source_file
          AND IS_ARRAY(r.payload:redemptions)       -- other shapes: see 06_validations
          -- redemption.member_id is NOT NULL: one document without it would fail
          -- the whole MERGE. Such documents are counted in 06_validations.
          AND (IS_VARCHAR(r.payload:member_id) OR IS_INTEGER(r.payload:member_id))  -- as Python
          AND NULLIF(TRIM(scalar_text(r.payload:member_id)), '') IS NOT NULL
          AND IS_OBJECT(f.value)
    )
    SELECT flat.* EXCLUDE (txn, copies_in_file),
        ARRAY_CONSTRUCT_COMPACT(
            -- Cast first: a JSON null is a VARIANT null, not SQL NULL.
            IFF(feed_date IS NULL, 'feed_date is mandatory', NULL),
            IFF(txn_date IS NULL, 'txn_date: invalid date', NULL),
            IFF(txn_date > feed_date, 'txn_date is after the feed date', NULL),
            -- No cast that can raise: OR is not guaranteed to short-circuit.
            IFF(IFF(TYPEOF(txn:miles_redeemed) = 'INTEGER',
                    COALESCE(miles_redeemed < 0, TRUE), TRUE),
                'miles_redeemed must be a non-negative integer', NULL),
            IFF(status IS NULL OR status NOT IN ('COMPLETED', 'PENDING', 'CANCELLED', 'REVERSED'),
                'status is not a known status', NULL),
            IFF(copies_in_file > 1, 'duplicate txn_id in feed', NULL)
        ) AS dq_errors
    FROM flat
    WHERE txn_id IS NOT NULL      -- cannot MERGE without a key; counted in 06_validations
    QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY record_no DESC) = 1
) s
ON t.txn_id = s.txn_id
WHEN MATCHED
     AND ARRAY_SIZE(s.dq_errors) = 0
     AND (s.feed_date > t.feed_date
          OR (s.feed_date = t.feed_date AND s.source_file >= t.source_file)
          OR NOT t.is_valid)
THEN UPDATE SET
    member_id = s.member_id, txn_date = s.txn_date, partner = s.partner,
    miles_redeemed = s.miles_redeemed, status = s.status, feed_date = s.feed_date,
    source_file = s.source_file, record_no = s.record_no,
    is_valid = ARRAY_SIZE(s.dq_errors) = 0, dq_errors = s.dq_errors,
    updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
    (txn_id, member_id, txn_date, partner, miles_redeemed, status, feed_date,
     source_file, record_no, is_valid, dq_errors)
VALUES
    (s.txn_id, s.member_id, s.txn_date, s.partner, s.miles_redeemed, s.status, s.feed_date,
     s.source_file, s.record_no, ARRAY_SIZE(s.dq_errors) = 0, s.dq_errors);

-- Joining back to member profiles -------------------------------------------------
-- member_id is the join key. Go through member_registry (one row per member,
-- clustered on member_id) to find the member's current country, so a query does
-- not have to scan all country tables. LEFT JOIN keeps redemptions for members
-- not (yet) in the profile feed; they are flagged as orphans rather than lost,
-- since the redemption feed can arrive before the profile feed.
CREATE OR REPLACE VIEW v_member_redemption AS
SELECT
    r.txn_id, r.txn_date, r.partner, r.miles_redeemed, r.status,
    r.member_id, m.member_name, m.country, m.tier_code, m.stale_member,
    (m.member_id IS NULL) AS orphan_redemption
FROM redemption r
LEFT JOIN member_registry g ON g.member_id = r.member_id
LEFT JOIN v_member_current m ON m.member_id = g.member_id AND m.country = g.country
WHERE r.is_valid;

-- Example: miles redeemed per country and tier last month.
-- SELECT country, tier_code, SUM(miles_redeemed) AS miles
-- FROM v_member_redemption
-- WHERE status = 'COMPLETED' AND txn_date >= DATEADD(month, -1, CURRENT_DATE())
-- GROUP BY 1, 2;
