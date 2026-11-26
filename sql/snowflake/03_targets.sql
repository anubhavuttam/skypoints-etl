-- =============================================================================
-- 03  Target layer: per-country member tables + routing registry
-- Deliverable 1 (country-specific target DDL)
--
-- Design:
--   * One table per country, as the brief asks (Table_India, ...). All share one
--     definition, created with CREATE TABLE ... LIKE so they cannot drift.
--   * PRIMARY KEY is informational in Snowflake (not enforced); uniqueness is
--     guaranteed by the routing step and asserted in 06_validations.
--   * member_registry is the routing index: member_id -> current country. It
--     makes "which table is this member in now?" one lookup instead of scanning
--     every country table, which matters at billions of rows.
--   * Permanent tables (Time Travel + Fail-safe) because this is the system of
--     record downstream teams read.
-- =============================================================================

USE SCHEMA skypoints.core;

-- Types and lengths follow the detail record layout (column, length, type):
--   Member Name 255 VARCHAR | Member ID 18 VARCHAR | Enrollment Date 8 DATE
--   Last Flight Date 8 DATE | Tier Code 5 CHAR | Agent Name 255 CHAR | State 5 CHAR
--   Country 5 CHAR | Post Code 5 INT | Date of Birth 8 DATE | Active Member 1 CHAR
-- One deliberate deviation: Post Code is VARCHAR(5), not INT. Postal codes are
-- identifiers, not quantities, and an INT drops leading zeros (US 02134 -> 2134),
-- which is exactly the defect the brief's staging table shows for DOB
-- (03051985 -> 3051985). Numeric-only content is still enforced in staging.
-- Snowflake CHAR(n) is stored like VARCHAR(n) (no blank padding).
CREATE TABLE IF NOT EXISTS member_country_template (
    member_id         VARCHAR(18)  NOT NULL,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         CHAR(5),
    agent_name        CHAR(255),
    state             CHAR(5),
    country           CHAR(5)      NOT NULL,   -- ISO 3166-1 alpha-3 after normalization
    post_code         VARCHAR(5),              -- see note above
    dob               DATE,
    is_active         CHAR(1),
    member_type       CHAR(1),                 -- I/C, only some extracts send it
    age               NUMBER(3),
    stale_member      BOOLEAN,
    source            VARCHAR      NOT NULL,
    source_file       VARCHAR      NOT NULL,
    record_no         NUMBER       NOT NULL,
    feed_date         DATE         NOT NULL,
    run_id            VARCHAR      NOT NULL,
    updated_at        TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_member PRIMARY KEY (member_id)
);

CREATE TABLE IF NOT EXISTS table_usa         LIKE member_country_template;
CREATE TABLE IF NOT EXISTS table_india       LIKE member_country_template;
CREATE TABLE IF NOT EXISTS table_australia   LIKE member_country_template;
CREATE TABLE IF NOT EXISTS table_canada      LIKE member_country_template;
CREATE TABLE IF NOT EXISTS table_philippines LIKE member_country_template;

-- Safety net for routing: a member whose country has no table (e.g. a new
-- ref_country row deployed before its table and INSERT ALL branch) lands here
-- instead of disappearing. 06_validations treats any row here as blocking.
CREATE TABLE IF NOT EXISTS member_unroutable LIKE member_country_template;

-- Large countries benefit from clustering on the routing/join key.
ALTER TABLE table_usa   CLUSTER BY (member_id);
ALTER TABLE table_india CLUSTER BY (member_id);

CREATE TABLE IF NOT EXISTS member_registry (
    member_id    VARCHAR(18) NOT NULL,
    country      VARCHAR(5)  NOT NULL,
    feed_date    DATE        NOT NULL,
    source_file  VARCHAR     NOT NULL,
    record_no    NUMBER      NOT NULL,
    run_id       VARCHAR     NOT NULL,
    updated_at   TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT pk_member_registry PRIMARY KEY (member_id)
)
CLUSTER BY (member_id);

-- One place to read "all current members", whatever their country.
CREATE OR REPLACE VIEW v_member_current AS
          SELECT * FROM table_usa
UNION ALL SELECT * FROM table_india
UNION ALL SELECT * FROM table_australia
UNION ALL SELECT * FROM table_canada
UNION ALL SELECT * FROM table_philippines;
