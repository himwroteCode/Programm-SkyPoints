-- CTL: run audit, file registry, country control, DQ results, table statistics and the as-of date.
CREATE TABLE IF NOT EXISTS CTL.COUNTRY_CONTROL (
    COUNTRY_CODE VARCHAR PRIMARY KEY,    -- ISO alpha-3
    COUNTRY_NAME VARCHAR,
    TARGET_TABLE VARCHAR,                -- GOLD table name
    ALIASES      VARCHAR[],              -- values accepted in the Country field
    IS_ENABLED   BOOLEAN DEFAULT TRUE,   -- off = rows are held, not rejected
    UPDATED_AT   TIMESTAMP
);
