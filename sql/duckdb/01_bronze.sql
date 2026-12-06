-- BRONZE: every line as received, every value a string. Nothing is rejected at this layer (FR-1, FR-2).
CREATE TABLE IF NOT EXISTS BRONZE.MEMBER_PROFILE_RAW (
    RUN_ID           VARCHAR NOT NULL,
    SOURCE_FILE      VARCHAR NOT NULL,
    SOURCE_LINE_NO   INTEGER NOT NULL,
    FEED_DATE        DATE    NOT NULL,
    RECORD_TYPE      VARCHAR,            -- H / D / T / anything else (DQ-11)
    RAW_LINE         VARCHAR,            -- the original line, for audit and rejects
    FIELD_COUNT      INTEGER,            -- data fields after the record type (DQ-14)
    MEMBER_NAME      VARCHAR,
    MEMBER_ID        VARCHAR,
    ENROLLMENT_DATE  VARCHAR,
    LAST_FLIGHT_DATE VARCHAR,
    TIER_CODE        VARCHAR,
    AGENT_NAME       VARCHAR,
    STATE            VARCHAR,
    COUNTRY          VARCHAR,
    POST_CODE        VARCHAR,
    DOB              VARCHAR,
    IS_ACTIVE        VARCHAR,
    LOADED_AT        TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS BRONZE.REDEMPTION_RAW (
    RUN_ID         VARCHAR NOT NULL,
    SOURCE_FILE    VARCHAR NOT NULL,
    SOURCE_LINE_NO INTEGER NOT NULL,     -- line (NDJSON) or array position of the member object
    FEED_DATE      DATE    NOT NULL,
    PAYLOAD        JSON,                 -- NULL when the text is not valid JSON (DQ-20)
    RAW_TEXT       VARCHAR,
    LOADED_AT      TIMESTAMP DEFAULT current_timestamp
);
