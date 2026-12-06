-- GOLD country table, one per CTL.COUNTRY_CONTROL row (rendered with {{ table }}); never hand-written.
-- Exactly one row per MEMBER_ID across all country tables (DQ-6, DQ-36).
CREATE TABLE IF NOT EXISTS GOLD.{{ table }} (
    MEMBER_ID             VARCHAR PRIMARY KEY,
    MEMBER_NAME           VARCHAR,
    ENROLLMENT_DATE       DATE,
    LAST_FLIGHT_DATE      DATE,
    TIER_CODE             VARCHAR,
    AGENT_NAME            VARCHAR,
    STATE                 VARCHAR,
    COUNTRY_CODE          VARCHAR,
    POST_CODE             VARCHAR,
    DOB                   DATE,
    IS_ACTIVE             VARCHAR,
    AGE                   INTEGER,           -- as of CTL.AS_OF, kept current by the ageing refresh (FR-21)
    STALE_MEMBER          VARCHAR,
    PREVIOUS_COUNTRY_CODE VARCHAR,           -- set when the member moved here from another country
    VALID_FROM            DATE,              -- since when this version is current (from Silver)
    RECORD_HASH           VARCHAR,
    SOURCE_FILE           VARCHAR,
    FEED_DATE             DATE,
    LAST_RUN_ID           VARCHAR,
    UPDATED_AT            TIMESTAMP
);
