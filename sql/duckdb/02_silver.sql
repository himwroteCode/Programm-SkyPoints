-- SILVER: staging (refilled every run), the SCD2 member history, redemptions and rejects (ADR-013).

-- Staging: the run's member rows, typed, standardised, with Age and Stale_Member derived and the DQ flags
-- set. Specification sample names on the right.
CREATE TABLE IF NOT EXISTS SILVER.STG_MEMBER (
    STAGED_BY_RUN_ID       VARCHAR NOT NULL,
    RUN_ID                 VARCHAR,
    SOURCE_FILE            VARCHAR,
    SOURCE_LINE_NO         INTEGER,
    FEED_DATE              DATE,
    RAW_LINE               VARCHAR,
    MEMBER_ID              VARCHAR,      -- Mem_Id
    MEMBER_NAME            VARCHAR,      -- Name
    ENROLLMENT_DATE        DATE,         -- Enroll_Dt
    LAST_FLIGHT_DATE       DATE,         -- Flight_Dt
    TIER_CODE              VARCHAR,      -- TIER
    AGENT_NAME             VARCHAR,
    STATE                  VARCHAR,
    COUNTRY_RAW            VARCHAR,      -- as received
    COUNTRY_CODE           VARCHAR,      -- County, ISO alpha-3 after alias mapping
    POST_CODE              VARCHAR,
    DOB                    DATE,
    DOB_REPAIRED           BOOLEAN,      -- 7-digit DOB padded to 8 (DQ-10)
    IS_ACTIVE              VARCHAR,      -- FLAG
    AGE                    INTEGER,      -- FR-4: completed years at FEED_DATE
    DAYS_SINCE_LAST_FLIGHT INTEGER,
    STALE_MEMBER           VARCHAR,      -- FR-5: 'Y' when more than stale_after_days since last flight
    RECORD_HASH            VARCHAR,      -- change detection; leaves out AGE and STALE_MEMBER
    IS_HELD                BOOLEAN,      -- country switched off: kept back, not rejected
    DQ_REJECT_REASON       VARCHAR,      -- first failing REJECT rule, NULL when clean
    DQ_WARNINGS            VARCHAR[],
    STAGED_AT              TIMESTAMP
);

-- The only stored member table: one row per member version (SCD2).
CREATE TABLE IF NOT EXISTS SILVER.MEMBER_HISTORY (
    MEMBER_ID              VARCHAR NOT NULL,
    MEMBER_NAME            VARCHAR NOT NULL,
    ENROLLMENT_DATE        DATE    NOT NULL,
    LAST_FLIGHT_DATE       DATE,
    TIER_CODE              VARCHAR,
    AGENT_NAME             VARCHAR,
    STATE                  VARCHAR,
    COUNTRY_CODE           VARCHAR,
    POST_CODE              VARCHAR,
    DOB                    DATE,
    IS_ACTIVE              VARCHAR,
    AGE                    INTEGER,      -- as of the version's FEED_DATE
    STALE_MEMBER           VARCHAR,
    DAYS_SINCE_LAST_FLIGHT INTEGER,
    DQ_WARNINGS            VARCHAR[],
    RECORD_HASH            VARCHAR,
    VALID_FROM             DATE    NOT NULL,
    VALID_TO               DATE,         -- VALID_FROM of the next version; NULL while current
    IS_CURRENT             BOOLEAN NOT NULL,
    SOURCE_FILE            VARCHAR,
    SOURCE_LINE_NO         INTEGER,
    FEED_DATE              DATE,
    LAST_RUN_ID            VARCHAR,      -- run that inserted the version
    CLOSED_BY_RUN_ID       VARCHAR,      -- run that closed it
    UPDATED_AT             TIMESTAMP
);

CREATE TABLE IF NOT EXISTS SILVER.REDEMPTION (
    TXN_ID         VARCHAR PRIMARY KEY,
    MEMBER_ID      VARCHAR,
    TXN_DATE       DATE,
    PARTNER        VARCHAR,
    MILES_REDEEMED BIGINT,
    STATUS         VARCHAR,
    DQ_WARNINGS    VARCHAR[],
    SOURCE_FILE    VARCHAR,
    FEED_DATE      DATE,
    LAST_RUN_ID    VARCHAR,
    UPDATED_AT     TIMESTAMP
);

-- One quarantine table for both feeds.
CREATE SEQUENCE IF NOT EXISTS SILVER.REJECT_SEQ;
CREATE TABLE IF NOT EXISTS SILVER.REJECTS (
    REJECT_ID        BIGINT DEFAULT nextval('SILVER.REJECT_SEQ'),
    RUN_ID           VARCHAR,
    FEED_TYPE        VARCHAR,            -- MEMBER / REDEMPTION
    SOURCE_FILE      VARCHAR,
    SOURCE_LINE_NO   INTEGER,
    FEED_DATE        DATE,
    COUNTRY_CODE     VARCHAR,
    RECORD_KEY       VARCHAR,            -- member_id or txn_id, when present
    RAW_RECORD       VARCHAR,            -- the record as received
    REASON_CODE      VARCHAR,            -- DQ rule id
    REASON_DETAIL    VARCHAR,
    SEVERITY         VARCHAR,
    REJECT_CLASS     VARCHAR,            -- AUTO_RETRY / CONFIG_FIX / SOURCE_FIX
    REPROCESS_STATUS VARCHAR DEFAULT 'NEW',
    REJECTED_AT      TIMESTAMP DEFAULT current_timestamp
);
