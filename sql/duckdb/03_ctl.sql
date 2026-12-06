-- CTL: run audit, file registry, country control, DQ results, table statistics and the as-of date.
CREATE TABLE IF NOT EXISTS CTL.COUNTRY_CONTROL (
    COUNTRY_CODE VARCHAR PRIMARY KEY,    -- ISO alpha-3
    COUNTRY_NAME VARCHAR,
    TARGET_TABLE VARCHAR,                -- GOLD table name
    ALIASES      VARCHAR[],              -- values accepted in the Country field
    IS_ENABLED   BOOLEAN DEFAULT TRUE,   -- off = rows are held, not rejected
    UPDATED_AT   TIMESTAMP
);

-- Rule catalogue (seeded from config/dq_rules.yaml + member_layout.yaml) and per-run results.
CREATE TABLE IF NOT EXISTS CTL.DQ_RULE (
    RULE_ID       VARCHAR,
    DESCRIPTION   VARCHAR,
    FEED_TYPE     VARCHAR,
    CHECK_LEVEL   VARCHAR,               -- FILE / ROW / SET / CROSS / RUN
    SEVERITY      VARCHAR,               -- REJECT / WARN / FAIL_FILE / FAIL_RUN / SKIP
    REJECT_CLASS  VARCHAR,               -- AUTO_RETRY / CONFIG_FIX / SOURCE_FIX
    PREDICATE_SQL VARCHAR,
    COLUMN_NAME   VARCHAR                -- for the generated column rules
);

CREATE TABLE IF NOT EXISTS CTL.DQ_RESULTS (
    RUN_ID       VARCHAR,
    RULE_ID      VARCHAR,
    FEED_TYPE    VARCHAR,
    CHECK_LEVEL  VARCHAR,
    SEVERITY     VARCHAR,
    FAILED_ROWS  BIGINT,
    CHECKED_ROWS BIGINT,
    RUN_AT       TIMESTAMP
);

-- The date Age and Stale_Member are computed against in the current view and Gold (FR-21).
-- One row; moves forward only.
CREATE TABLE IF NOT EXISTS CTL.AS_OF (
    AS_OF_DATE        DATE,
    UPDATED_BY_RUN_ID VARCHAR,
    UPDATED_AT        TIMESTAMP
);
INSERT INTO CTL.AS_OF SELECT NULL, NULL, current_timestamp WHERE NOT EXISTS (SELECT 1 FROM CTL.AS_OF);

-- Rows per table per run, and the proof that they add up (DQ-39).
CREATE TABLE IF NOT EXISTS CTL.TABLE_STATS (
    RUN_ID          VARCHAR,
    AS_OF_DATE      DATE,
    TABLE_NAME      VARCHAR,
    COUNTRY_CODE    VARCHAR,
    ROWS_BEFORE     BIGINT,
    ROWS_INSERTED   BIGINT,
    ROWS_UPDATED    BIGINT,
    ROWS_DELETED    BIGINT,
    ROWS_AFTER      BIGINT,
    FLOW_BALANCED   BOOLEAN,             -- before + inserted - deleted = after
    STALE_PCT       DECIMAL(5, 2),
    CAPTURED_AT     TIMESTAMP
);
