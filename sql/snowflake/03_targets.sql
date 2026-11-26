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

CREATE TABLE IF NOT EXISTS member_country_template (
    member_id         VARCHAR(18)  NOT NULL,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country           VARCHAR(5)   NOT NULL,
    post_code         VARCHAR(5),
    dob               DATE,
    is_active         VARCHAR(1),
    member_type       VARCHAR(1),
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
