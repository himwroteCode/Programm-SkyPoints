-- SILVER: staging (refilled every run), SCD2 member history, redemptions, rejects (ADR-013, ADR-014).
USE SCHEMA SKYPOINTS.SILVER;

-- Staging: the run's member rows, typed, with Age and Stale_Member derived and DQ flags set.
-- Transient with no Time Travel: emptied and refilled by every run (INSERT OVERWRITE).
-- Specification sample staging names on the right.
CREATE TRANSIENT TABLE IF NOT EXISTS STG_MEMBER (
  STAGED_BY_RUN_ID       STRING NOT NULL,
  RUN_ID                 STRING,
  SOURCE_FILE            STRING,
  SOURCE_LINE_NO         NUMBER,
  FEED_DATE              DATE,
  RAW_LINE               STRING,
  MEMBER_ID              VARCHAR(18),     -- Mem_Id
  MEMBER_NAME            VARCHAR(255),    -- Name
  ENROLLMENT_DATE        DATE,            -- Enroll_Dt
  LAST_FLIGHT_DATE       DATE,            -- Flight_Dt
  TIER_CODE              VARCHAR(5),      -- TIER
  AGENT_NAME             VARCHAR(255),
  STATE                  VARCHAR(5),
  COUNTRY_RAW            VARCHAR(50),
  COUNTRY_CODE           CHAR(3),         -- County, ISO alpha-3 after alias mapping
  POST_CODE              VARCHAR(10),
  DOB                    DATE,
  DOB_REPAIRED           BOOLEAN,
  IS_ACTIVE              CHAR(1),         -- FLAG
  AGE                    NUMBER(3),       -- FR-4: completed years at FEED_DATE
  DAYS_SINCE_LAST_FLIGHT NUMBER,
  STALE_MEMBER           CHAR(1),         -- FR-5
  RECORD_HASH            STRING,
  IS_HELD                BOOLEAN,
  DQ_REJECT_REASON       STRING,
  DQ_WARNINGS            ARRAY,
  STAGED_AT              TIMESTAMP_NTZ
) DATA_RETENTION_TIME_IN_DAYS = 0;

-- The only stored member table: one row per member version.
CREATE TABLE IF NOT EXISTS MEMBER_HISTORY (
  MEMBER_ID              VARCHAR(18)  NOT NULL,
  MEMBER_NAME            VARCHAR(255) NOT NULL,
  ENROLLMENT_DATE        DATE         NOT NULL,
  LAST_FLIGHT_DATE       DATE,
  TIER_CODE              VARCHAR(5),
  AGENT_NAME             VARCHAR(255),
  STATE                  VARCHAR(5),
  COUNTRY_CODE           CHAR(3),
  POST_CODE              VARCHAR(10),
  DOB                    DATE,
  IS_ACTIVE              CHAR(1),
  AGE                    NUMBER(3),
  STALE_MEMBER           CHAR(1),
  DAYS_SINCE_LAST_FLIGHT NUMBER,
  DQ_WARNINGS            ARRAY,
  RECORD_HASH            STRING,
  VALID_FROM             DATE         NOT NULL,
  VALID_TO               DATE,
  IS_CURRENT             BOOLEAN      NOT NULL,
  SOURCE_FILE            STRING,
  SOURCE_LINE_NO         NUMBER,
  FEED_DATE              DATE,
  LAST_RUN_ID            STRING,
  CLOSED_BY_RUN_ID       STRING,
  UPDATED_AT             TIMESTAMP_NTZ
) CLUSTER BY (COUNTRY_CODE, FEED_DATE);

CREATE TABLE IF NOT EXISTS REDEMPTION (
  TXN_ID         VARCHAR(50) PRIMARY KEY,
  MEMBER_ID      VARCHAR(18),
  TXN_DATE       DATE,
  PARTNER        VARCHAR(100),
  MILES_REDEEMED NUMBER(12, 0),
  STATUS         VARCHAR(20),
  DQ_WARNINGS    ARRAY,
  SOURCE_FILE    STRING,
  FEED_DATE      DATE,
  LAST_RUN_ID    STRING,
  UPDATED_AT     TIMESTAMP_NTZ
) CLUSTER BY (TXN_DATE);

CREATE TABLE IF NOT EXISTS REJECTS (
  REJECT_ID        STRING DEFAULT UUID_STRING(),
  RUN_ID           STRING,
  FEED_TYPE        STRING,
  SOURCE_FILE      STRING,
  SOURCE_LINE_NO   NUMBER,
  FEED_DATE        DATE,
  COUNTRY_CODE     CHAR(3),
  RECORD_KEY       STRING,
  RAW_RECORD       STRING,
  REASON_CODE      STRING,
  REASON_DETAIL    STRING,
  SEVERITY         STRING,
  REJECT_CLASS     STRING,
  REPROCESS_STATUS STRING DEFAULT 'NEW',
  REJECTED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (REASON_CODE, FEED_DATE);
