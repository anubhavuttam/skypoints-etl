-- =============================================================================
-- 01  Landing (raw) layer: DDL + ingestion
-- Deliverable 1 (raw/landing DDL)
--
-- Design:
--   * Everything lands as VARCHAR, exactly as received. Typing happens in staging,
--     so a bad value never blocks a load and is never silently coerced.
--   * Every row carries lineage: file name, row number, load time. The feed date
--     is parsed from the file name in staging, because COPY transformations
--     only allow a subset of SQL functions.
--   * TRANSIENT tables: landing data is reproducible from the stage, so we skip
--     Fail-safe storage costs on billions of rows per day.
--   * Snowpipe auto-ingests files as they arrive; COPY tracks loaded files for
--     64 days, so re-dropping a file does not double-load it.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS skypoints;
CREATE SCHEMA IF NOT EXISTS skypoints.landing;
CREATE SCHEMA IF NOT EXISTS skypoints.staging;
CREATE SCHEMA IF NOT EXISTS skypoints.core;
USE SCHEMA skypoints.landing;

-- File formats --------------------------------------------------------------
-- Lines look like |H|...  or |D|... : the leading pipe makes $1 empty and the
-- record type $2. Column-count mismatches must not abort the file; they are
-- caught in staging.
CREATE OR REPLACE FILE FORMAT ff_member_pipe
  TYPE = CSV
  FIELD_DELIMITER = '|'
  SKIP_HEADER = 0
  TRIM_SPACE = TRUE
  EMPTY_FIELD_AS_NULL = TRUE
  -- NULL_IF applies to every column, names included, so it lists only tokens that
  -- are safe for a name: blank and NULL (each casing; NULL_IF is case-sensitive).
  -- NA / N/A / NONE are nulled per column in 02_staging, for coded and date
  -- fields only: "Na" is a real surname. Mirrors staging.FREE_TEXT_NULL_TOKENS.
  NULL_IF = ('', 'NULL', 'Null', 'null')
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
  ENCODING = 'UTF8';

CREATE OR REPLACE FILE FORMAT ff_redemption_json
  TYPE = JSON
  STRIP_OUTER_ARRAY = TRUE;   -- accepts one document, an array, or NDJSON

-- External stage (bucket and integration names are placeholders) --------------
CREATE STAGE IF NOT EXISTS stg_source_feeds
  URL = 's3://skypoints-source-feeds/'
  STORAGE_INTEGRATION = si_skypoints_feeds
  DIRECTORY = (ENABLE = TRUE, AUTO_REFRESH = TRUE);   -- lets v_unexpected_files list it

-- Raw member profiles --------------------------------------------------------
CREATE TRANSIENT TABLE IF NOT EXISTS raw_member (
    record_type       VARCHAR,          -- 'H' header / 'D' detail
    member_name       VARCHAR,
    member_id         VARCHAR,
    enrollment_date   VARCHAR,
    last_flight_date  VARCHAR,
    tier_code         VARCHAR,
    agent_name        VARCHAR,
    state             VARCHAR,
    country           VARCHAR,
    dob               VARCHAR,
    is_active         VARCHAR,
    post_code         VARCHAR,          -- in the layout, absent from the sample header
    member_type       VARCHAR,          -- only some country extracts send this
    overflow          VARCHAR,          -- an 11th data field ($13); must be NULL (see COPY)
    source            VARCHAR      NOT NULL,
    source_file       VARCHAR      NOT NULL,
    record_no         NUMBER       NOT NULL,
    loaded_at         TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Raw redemption feed: one VARIANT document per member -------------------------
CREATE TRANSIENT TABLE IF NOT EXISTS raw_redemption (
    payload      VARIANT       NOT NULL,
    source_file  VARCHAR       NOT NULL,
    record_no    NUMBER        NOT NULL,
    loaded_at    TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Ingestion -------------------------------------------------------------------
-- Column positions follow the SAMPLE header (10 fields, no Post_Code). The
-- detail layout table lists Post Code at file position 9 (11 fields, between
-- Country and DOB). The two disagree, so a feed in the layout's shape needs its
-- own pipe mapping $11 -> post_code and $12/$13 -> dob/is_active. The header row
-- itself is landed, so 06_validations can assert which shape each file has.
-- (The Python reader maps by header name and handles both shapes.)
--
-- Field-count check: with ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE, COPY would
-- silently drop extra fields. $13 is landed as `overflow`; staging rejects any
-- line where it is not NULL. A line with FEWER fields cannot be told apart from
-- trailing blank optional fields this way. Catching that too needs the line
-- landed whole (FIELD_DELIMITER = NONE) and split in staging, which is the next
-- step if the source system is known to drop fields. The Python reader does
-- reject short lines.
CREATE PIPE IF NOT EXISTS pipe_member_flat_file AUTO_INGEST = TRUE AS
COPY INTO raw_member (
    record_type, member_name, member_id, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country, dob, is_active, overflow, source, source_file, record_no
)
FROM (
    SELECT $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
           'flat_file',
           METADATA$FILENAME,
           METADATA$FILE_ROW_NUMBER
    FROM @stg_source_feeds/members/
)
FILE_FORMAT = (FORMAT_NAME = 'ff_member_pipe')
PATTERN = '.*members_[0-9]{8}(_[0-9]{6}([0-9]{2})?)?\\.txt'   -- <name>_<YYYYMMDD>[_<HHMMSS[TT]>]
ON_ERROR = CONTINUE;      -- bad lines are reported by VALIDATE / COPY_HISTORY, not fatal

CREATE PIPE IF NOT EXISTS pipe_redemption AUTO_INGEST = TRUE AS
COPY INTO raw_redemption (payload, source_file, record_no)
FROM (
    SELECT $1, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER
    FROM @stg_source_feeds/redemptions/
)
FILE_FORMAT = (FORMAT_NAME = 'ff_redemption_json')
PATTERN = '.*redemptions_[0-9]{8}(_[0-9]{6}([0-9]{2})?)?\\.json'
ON_ERROR = CONTINUE;

-- Files the pipes' PATTERNs skip are never loaded and would go unnoticed (the
-- Python pipeline quarantines and reports them). List them for 06_validations.
CREATE OR REPLACE VIEW v_unexpected_files AS
SELECT relative_path, size, last_modified
FROM DIRECTORY(@stg_source_feeds)
WHERE NOT (relative_path RLIKE 'members/(.*/)?members_[0-9]{8}(_[0-9]{6}([0-9]{2})?)?\\.txt'
        OR relative_path RLIKE 'redemptions/(.*/)?redemptions_[0-9]{8}(_[0-9]{6}([0-9]{2})?)?\\.json');

-- Lines that failed to parse during COPY (ON_ERROR = CONTINUE skips them) are
-- listed here for triage, for both feeds; 06_validations reports the count.
-- Fully qualified on purpose: information_schema and the table_name argument
-- resolve against the QUERYING session's database/schema, not the view's, so
-- unqualified names only work when queried from skypoints.landing (found on a
-- real account: 06_validations, run from core, failed with RAW_MEMBER missing).
CREATE OR REPLACE VIEW v_copy_errors AS
SELECT 'RAW_MEMBER' AS target_table, file_name, first_error_message,
       first_error_line_number, error_count, last_load_time
FROM TABLE(skypoints.information_schema.copy_history(
        table_name => 'SKYPOINTS.LANDING.RAW_MEMBER',
        start_time => DATEADD(day, -7, CURRENT_TIMESTAMP())))
WHERE error_count > 0
UNION ALL
SELECT 'RAW_REDEMPTION', file_name, first_error_message,
       first_error_line_number, error_count, last_load_time
FROM TABLE(skypoints.information_schema.copy_history(
        table_name => 'SKYPOINTS.LANDING.RAW_REDEMPTION',
        start_time => DATEADD(day, -7, CURRENT_TIMESTAMP())))
WHERE error_count > 0;
