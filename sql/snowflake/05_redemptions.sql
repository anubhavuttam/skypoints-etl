-- =============================================================================
-- 05  Redemption feed: flatten JSON, join back to members
-- Deliverable 4
--
-- Grain: one row per redemption transaction (txn_id). The member document's
-- fields (member_id, feed_date) are repeated on each of its transactions.
-- LATERAL FLATTEN explodes the redemptions array; OUTER => FALSE drops members
-- with no redemptions that day (there is nothing to record).
-- MERGE on txn_id makes reloading a file idempotent, and lets a later feed move
-- a transaction from PENDING to COMPLETED.
-- =============================================================================

USE SCHEMA skypoints.core;

CREATE TABLE IF NOT EXISTS redemption (
    txn_id          VARCHAR      NOT NULL,
    member_id       VARCHAR(18)  NOT NULL,
    txn_date        DATE,
    partner         VARCHAR,
    miles_redeemed  NUMBER(12),
    status          VARCHAR(16),
    feed_date       DATE,
    source_file     VARCHAR      NOT NULL,
    record_no       NUMBER       NOT NULL,
    is_valid        BOOLEAN      NOT NULL,
    dq_errors       ARRAY,
    updated_at      TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_redemption PRIMARY KEY (txn_id)
)
CLUSTER BY (txn_date);

MERGE INTO redemption t
USING (
    SELECT * FROM (
        SELECT
            f.value:txn_id::VARCHAR                                   AS txn_id,
            r.payload:member_id::VARCHAR                              AS member_id,
            TRY_TO_DATE(f.value:txn_date::VARCHAR, 'YYYYMMDD')        AS txn_date,
            f.value:partner::VARCHAR                                  AS partner,
            TRY_TO_NUMBER(f.value:miles_redeemed::VARCHAR)            AS miles_redeemed,
            UPPER(f.value:status::VARCHAR)                            AS status,
            TRY_TO_DATE(r.payload:feed_date::VARCHAR, 'YYYYMMDD')     AS feed_date,
            r.source_file,
            r.record_no,
            ARRAY_CONSTRUCT_COMPACT(
                -- Cast first: a JSON null is a VARIANT null, not SQL NULL.
                IFF(f.value:txn_id::VARCHAR IS NULL, 'txn_id is mandatory', NULL),
                IFF(r.payload:member_id::VARCHAR IS NULL, 'member_id is mandatory', NULL),
                IFF(TRY_TO_DATE(f.value:txn_date::VARCHAR, 'YYYYMMDD') IS NULL,
                    'txn_date: invalid date', NULL),
                IFF(TRY_TO_DATE(f.value:txn_date::VARCHAR, 'YYYYMMDD')
                      > TRY_TO_DATE(r.payload:feed_date::VARCHAR, 'YYYYMMDD'),
                    'txn_date is after the feed date', NULL),
                IFF(TYPEOF(f.value:miles_redeemed) <> 'INTEGER'
                      OR f.value:miles_redeemed::NUMBER < 0,
                    'miles_redeemed must be a non-negative integer', NULL),
                IFF(UPPER(f.value:status::VARCHAR)
                      NOT IN ('COMPLETED', 'PENDING', 'CANCELLED', 'REVERSED'),
                    'status is not a known status', NULL)
            ) AS dq_errors
        FROM skypoints.landing.raw_redemption r,
             LATERAL FLATTEN(input => r.payload:redemptions) f
        WHERE r.source_file = $source_file
    )
    WHERE txn_id IS NOT NULL                        -- cannot MERGE without a key
    QUALIFY ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY record_no DESC) = 1
) s
ON t.txn_id = s.txn_id
WHEN MATCHED THEN UPDATE SET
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
