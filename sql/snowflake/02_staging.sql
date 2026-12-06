-- =============================================================================
-- 02  Staging layer: DDL + load with derived columns and DQ results
-- Deliverables 1 (staging DDL), 2 (Age, Stale_Member), 5 (record-level checks)
--
-- Design:
--   * Every landed detail row goes to staging, valid or not. dq_errors is an
--     ARRAY of failed rules; is_valid = ARRAY_SIZE(dq_errors) = 0. Only valid
--     rows are routed. Nothing is silently dropped.
--   * TRY_TO_DATE never throws; a non-null input that yields NULL is a DQ error.
--   * Compact dates must be exactly 8 digits. Only the month-first DOB gets a
--     leading-zero repair (sample staging shows DOB 3051985); a 7-digit
--     YYYYMMDD value is truncated, never padded into the year 201.
--   * Age and Stale_Member are computed against the FEED date, not
--     CURRENT_DATE, so reprocessing a historical file gives the same answer.
--   * Incremental: a stream on raw_member feeds this load, so each run only
--     touches new rows.
-- =============================================================================

USE SCHEMA skypoints.staging;

CREATE TRANSIENT TABLE IF NOT EXISTS stg_member (
    member_id         VARCHAR,
    member_name       VARCHAR,
    enrollment_date   DATE,
    last_flight_date  DATE,
    tier_code         VARCHAR,
    agent_name        VARCHAR,
    state             VARCHAR,
    country           VARCHAR,          -- normalized ISO 3166-1 alpha-3
    post_code         VARCHAR,
    dob               DATE,
    is_active         VARCHAR,
    member_type       VARCHAR,
    age               NUMBER(5),        -- derived; wide enough for the invalid rows
                                        -- staging must also hold (DOB year 0001)
    stale_member      BOOLEAN,          -- derived: > 90 days since last flight
    source            VARCHAR,
    source_file       VARCHAR,
    record_no         NUMBER,
    feed_date         DATE,
    run_id            VARCHAR,
    is_valid          BOOLEAN,
    dq_errors         ARRAY,
    dq_warnings       ARRAY,
    staged_at         TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY (feed_date);

-- Country code aliases; add rows here, not CASE branches, when a feed changes.
CREATE TABLE IF NOT EXISTS skypoints.core.ref_country (
    alias       VARCHAR(10) PRIMARY KEY,
    iso3        VARCHAR(3)  NOT NULL,
    table_name  VARCHAR     NOT NULL
);
MERGE INTO skypoints.core.ref_country t
USING (SELECT column1 alias, column2 iso3, column3 table_name FROM VALUES
         ('USA','USA','TABLE_USA'), ('US','USA','TABLE_USA'),
         ('IND','IND','TABLE_INDIA'), ('IN','IND','TABLE_INDIA'),
         ('AUS','AUS','TABLE_AUSTRALIA'), ('AU','AUS','TABLE_AUSTRALIA'),
         ('CAN','CAN','TABLE_CANADA'), ('CA','CAN','TABLE_CANADA'),
         ('PHL','PHL','TABLE_PHILIPPINES'), ('PH','PHL','TABLE_PHILIPPINES'),
         ('PHIL','PHL','TABLE_PHILIPPINES')) s
ON t.alias = s.alias
WHEN NOT MATCHED THEN INSERT VALUES (s.alias, s.iso3, s.table_name);

-- A stream only sees rows added AFTER it is created: deploy this before the
-- first COPY. If raw_member already holds rows, add SHOW_INITIAL_ROWS = TRUE.
CREATE STREAM IF NOT EXISTS skypoints.landing.raw_member_new
  ON TABLE skypoints.landing.raw_member APPEND_ONLY = TRUE;

-- Load ------------------------------------------------------------------------
-- $run_id is set by the orchestrator (task / Airflow) for each batch.
INSERT INTO stg_member (
    member_id, member_name, enrollment_date, last_flight_date, tier_code, agent_name, state,
    country, post_code, dob, is_active, member_type, age, stale_member, source, source_file,
    record_no, feed_date, run_id, is_valid, dq_errors, dq_warnings
)
WITH tok AS (
    -- NA / N/A / NONE mean "missing" for coded and date fields only (names keep
    -- them: "Na" is a real surname). Same rule as staging._clean in Python.
    SELECT
        r.* EXCLUDE (loaded_at, member_id, enrollment_date, last_flight_date, tier_code,
                     state, country, post_code, dob, is_active, member_type),
        IFF(UPPER(TRIM(r.member_id))        IN ('NA', 'N/A', 'NONE'), NULL, r.member_id)        AS member_id,
        IFF(UPPER(TRIM(r.enrollment_date))  IN ('NA', 'N/A', 'NONE'), NULL, r.enrollment_date)  AS enrollment_date,
        IFF(UPPER(TRIM(r.last_flight_date)) IN ('NA', 'N/A', 'NONE'), NULL, r.last_flight_date) AS last_flight_date,
        IFF(UPPER(TRIM(r.tier_code))        IN ('NA', 'N/A', 'NONE'), NULL, r.tier_code)        AS tier_code,
        IFF(UPPER(TRIM(r.state))            IN ('NA', 'N/A', 'NONE'), NULL, r.state)            AS state,
        IFF(UPPER(TRIM(r.country))          IN ('NA', 'N/A', 'NONE'), NULL, r.country)          AS country,
        IFF(UPPER(TRIM(r.post_code))        IN ('NA', 'N/A', 'NONE'), NULL, r.post_code)        AS post_code,
        IFF(UPPER(TRIM(r.dob))              IN ('NA', 'N/A', 'NONE'), NULL, r.dob)              AS dob,
        IFF(UPPER(TRIM(r.is_active))        IN ('NA', 'N/A', 'NONE'), NULL, r.is_active)        AS is_active,
        IFF(UPPER(TRIM(r.member_type))      IN ('NA', 'N/A', 'NONE'), NULL, r.member_type)      AS member_type
    FROM skypoints.landing.raw_member_new r
    WHERE r.record_type = 'D'
),
hdr AS (
    -- COPY maps by position, so a file whose columns are reordered or renamed
    -- would load into the wrong fields. Its header must match the layout
    -- exactly (Python maps by name and quarantines such files instead).
    -- One row per file: a duplicated header must not multiply the detail rows
    -- in the join below, and it fails the check (COUNT(*) = 1).
    SELECT source_file,
           COUNT(*) = 1 AND BOOLAND_AGG(COALESCE(
               member_name = 'Member_Name' AND member_id = 'Member_Id'
               AND enrollment_date = 'Enrollment_Date' AND last_flight_date = 'Last_Flight_Date'
               AND tier_code = 'Tier_Code' AND agent_name = 'Agent_Name' AND state = 'State'
               AND country = 'Country' AND dob = 'DOB' AND is_active = 'Is_Active'
               AND overflow IS NULL, FALSE))                           AS header_ok
    FROM skypoints.landing.raw_member_new
    WHERE record_type = 'H'
    GROUP BY source_file
),
src AS (
    SELECT
        r.*,
        COALESCE(h.header_ok, FALSE)     AS header_ok,
        -- <name>_<YYYYMMDD>[_<HHMMSS[TT]>].<ext>: group 1 is the feed date.
        TRY_TO_DATE(REGEXP_SUBSTR(r.source_file,
                                  '_([0-9]{8})(_[0-9]{6}([0-9]{2})?)?\\.[A-Za-z0-9]+$',
                                  1, 1, 'e', 1),
                    'YYYYMMDD')  AS feed_date,
        NULLIF(TRIM(r.member_name), '')  AS name_t,
        NULLIF(TRIM(r.member_id), '')    AS id_t,
        UPPER(TRIM(r.tier_code))         AS tier_t,
        UPPER(TRIM(r.country))           AS country_t,
        -- Flat file: dates YYYYMMDD, DOB MMDDYYYY (assumption, see README).
        IFF(r.enrollment_date RLIKE '[0-9]{8}',
            TRY_TO_DATE(r.enrollment_date, 'YYYYMMDD'), NULL)              AS enroll_d,
        IFF(r.last_flight_date RLIKE '[0-9]{8}',
            TRY_TO_DATE(r.last_flight_date, 'YYYYMMDD'), NULL)             AS flight_d,
        IFF(r.dob RLIKE '[0-9]{7,8}',
            TRY_TO_DATE(LPAD(r.dob, 8, '0'), 'MMDDYYYY'), NULL)            AS dob_d
    FROM tok r
    LEFT JOIN hdr h ON h.source_file = r.source_file
),
typed AS (
    SELECT s.*, c.iso3,
        -- Full years on the feed date: year difference, minus one if this year's
        -- birthday (month, day) has not been reached. Same rule as staging.age_on
        -- in Python. MONTHS_BETWEEN would treat month-ends as whole months and
        -- give a 29-Feb birthday its new year on 28-Feb.
        DATEDIFF(year, s.dob_d, s.feed_date)
          - IFF(MONTH(s.feed_date) * 100 + DAY(s.feed_date)
                  < MONTH(s.dob_d) * 100 + DAY(s.dob_d), 1, 0)            AS age_y
    FROM src s
    LEFT JOIN skypoints.core.ref_country c ON c.alias = s.country_t
)
SELECT
    id_t, name_t, enroll_d, flight_d, tier_t,
    NULLIF(TRIM(agent_name), ''), UPPER(TRIM(state)), iso3, NULLIF(TRIM(post_code), ''),
    dob_d, UPPER(TRIM(is_active)), UPPER(TRIM(member_type)),
    age_y,                                                     -- NULL when DOB is NULL
    IFF(flight_d IS NULL, NULL, DATEDIFF(day, flight_d, feed_date) > 90),
    source, source_file, record_no, feed_date, $run_id,
    ARRAY_SIZE(errs) = 0,
    errs,
    warns
FROM (
    SELECT t.*,
        ARRAY_CONSTRUCT_COMPACT(
            IFF(name_t IS NULL, 'member_name is mandatory', NULL),
            IFF(id_t   IS NULL, 'member_id is mandatory', NULL),
            IFF(enrollment_date IS NULL, 'enrollment_date is mandatory', NULL),
            IFF(enrollment_date IS NOT NULL AND enroll_d IS NULL, 'enrollment_date: invalid date', NULL),
            IFF(last_flight_date IS NOT NULL AND flight_d IS NULL, 'last_flight_date: invalid date', NULL),
            IFF(dob IS NOT NULL AND dob_d IS NULL, 'dob: invalid date', NULL),
            IFF(feed_date IS NULL, 'feed_date: file name has no valid YYYYMMDD', NULL),
            IFF(NOT header_ok, 'header does not match the layout (columns renamed, reordered or duplicated)', NULL),
            IFF(country_t IS NULL, 'country is required to route the member', NULL),
            IFF(country_t IS NOT NULL AND iso3 IS NULL, 'country is not a known country code', NULL),
            IFF(LENGTH(name_t) > 255, 'member_name exceeds 255 characters', NULL),
            IFF(LENGTH(id_t) > 18, 'member_id exceeds 18 characters', NULL),
            IFF(LENGTH(tier_t) > 5, 'tier_code exceeds 5 characters', NULL),
            IFF(LENGTH(TRIM(state)) > 5, 'state exceeds 5 characters', NULL),
            IFF(LENGTH(TRIM(is_active)) > 1, 'is_active exceeds 1 characters', NULL),
            -- Every length the target DDL enforces must be checked here; otherwise
            -- one over-long value fails the whole INSERT ALL in 04.
            IFF(LENGTH(TRIM(agent_name)) > 255, 'agent_name exceeds 255 characters', NULL),
            IFF(LENGTH(TRIM(member_type)) > 1, 'member_type exceeds 1 characters', NULL),
            IFF(overflow IS NOT NULL, 'line has more fields than the header', NULL),
            IFF(post_code IS NOT NULL AND NOT TRIM(post_code) RLIKE '[0-9]+', 'post_code is not numeric', NULL),
            IFF(LENGTH(TRIM(post_code)) > 5, 'post_code exceeds 5 characters', NULL),
            IFF(dob_d < '1900-01-01'::DATE, 'dob is before 1900', NULL),
            IFF(enroll_d < '1900-01-01'::DATE, 'enrollment_date is before 1900', NULL),
            IFF(flight_d < '1900-01-01'::DATE, 'last_flight_date is before 1900', NULL),
            IFF(dob_d > feed_date, 'dob is after the feed date', NULL),
            IFF(enroll_d > feed_date, 'enrollment_date is after the feed date', NULL),
            IFF(flight_d > feed_date, 'last_flight_date is after the feed date', NULL),
            IFF(flight_d < enroll_d, 'last_flight_date is before enrollment', NULL)
        ) AS errs,
        ARRAY_CONSTRUCT_COMPACT(
            IFF(iso3 IS NOT NULL AND iso3 <> country_t, 'country code normalized', NULL),
            IFF(id_t RLIKE '[0-9]{1,5}', 'member_id shorter than 6 digits, possibly truncated', NULL),
            IFF(tier_t NOT IN ('SLV', 'GLD', 'PLT'), 'tier_code is not a known tier', NULL),
            IFF(UPPER(TRIM(is_active)) NOT IN ('A', 'I'), 'is_active is not A or I', NULL),
            IFF(age_y > 120, 'age is implausible', NULL),
            IFF(UPPER(TRIM(member_type)) NOT IN ('I', 'C'), 'member_type is not I or C', NULL)
        ) AS warns
    FROM typed t
);

-- Within-file duplicate keys (set-level rule) -----------------------------------
UPDATE stg_member s
SET dq_warnings = ARRAY_APPEND(s.dq_warnings, 'duplicate member_id in file')
FROM (
    SELECT source_file, member_id
    FROM stg_member
    WHERE run_id = $run_id AND member_id IS NOT NULL AND is_valid  -- as in Python
    GROUP BY 1, 2
    HAVING COUNT(*) > 1
) d
WHERE s.run_id = $run_id AND s.source_file = d.source_file AND s.member_id = d.member_id
  AND s.is_valid;
