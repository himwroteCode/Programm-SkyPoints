-- GOLD: country tables (FR-7). One per CTL.COUNTRY_CONTROL row, created from the template by
-- SP_ONBOARD_COUNTRY_TABLES (50_publish_gold.sql); never hand-written.
USE SCHEMA SKYPOINTS.GOLD;

CREATE TABLE IF NOT EXISTS TABLE_TEMPLATE (
  MEMBER_ID             VARCHAR(18) PRIMARY KEY,   -- not enforced by Snowflake: guaranteed by the MERGE, checked by DQ-6
  MEMBER_NAME           VARCHAR(255),
  ENROLLMENT_DATE       DATE,
  LAST_FLIGHT_DATE      DATE,
  TIER_CODE             VARCHAR(5),
  AGENT_NAME            VARCHAR(255),
  STATE                 VARCHAR(5),
  COUNTRY_CODE          CHAR(3),
  POST_CODE             VARCHAR(10),
  DOB                   DATE,
  IS_ACTIVE             CHAR(1),
  AGE                   NUMBER(3),
  STALE_MEMBER          CHAR(1),
  PREVIOUS_COUNTRY_CODE CHAR(3),
  VALID_FROM            DATE,
  RECORD_HASH           STRING,
  SOURCE_FILE           STRING,
  FEED_DATE             DATE,
  LAST_RUN_ID           STRING,
  UPDATED_AT            TIMESTAMP_NTZ
);
