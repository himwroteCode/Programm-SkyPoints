-- BRONZE: landing tables, every value as received (FR-1, FR-2), and the external stage on Azure Blob (ADR-004).
USE SCHEMA SKYPOINTS.BRONZE;

CREATE STORAGE INTEGRATION IF NOT EXISTS AZ_LANDING_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE
  AZURE_TENANT_ID = '<tenant-id>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<account>.blob.core.windows.net/skypoints-landing/');

-- Both feeds are read line by line: the member file is split and mapped by header name in SQL
-- (SILVER.V_MEMBER_CLEANSED), and a malformed JSON line is kept as text so it can be rejected (DQ-20).
CREATE FILE FORMAT IF NOT EXISTS FF_LINES
  TYPE = CSV FIELD_DELIMITER = NONE RECORD_DELIMITER = '\n' SKIP_BLANK_LINES = TRUE
  ENCODING = 'UTF8' TRIM_SPACE = FALSE COMPRESSION = AUTO;

CREATE STAGE IF NOT EXISTS LANDING
  STORAGE_INTEGRATION = AZ_LANDING_INT
  URL = 'azure://<account>.blob.core.windows.net/skypoints-landing/'
  DIRECTORY = (ENABLE = TRUE)
  FILE_FORMAT = FF_LINES;

-- One row per line, exactly as received. Splitting and typing happen in the Silver views, so a bad value never
-- fails the COPY of a billion-row file. (Locally the Python reader also splits the line into columns.)
CREATE TRANSIENT TABLE IF NOT EXISTS MEMBER_PROFILE_RAW (
  RUN_ID          STRING        NOT NULL,
  SOURCE_FILE     STRING        NOT NULL,   -- path relative to the stage, = CTL.FILE_REGISTRY.FILE_NAME
  SOURCE_LINE_NO  NUMBER        NOT NULL,
  FEED_DATE       DATE          NOT NULL,
  RECORD_TYPE     STRING,                   -- H / D / T / anything else (DQ-11)
  RAW_LINE        STRING,
  LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;

-- NDJSON: one member object per line (the production format; a pretty-printed single object is a local case).
CREATE TRANSIENT TABLE IF NOT EXISTS REDEMPTION_RAW (
  RUN_ID          STRING        NOT NULL,
  SOURCE_FILE     STRING        NOT NULL,
  SOURCE_LINE_NO  NUMBER        NOT NULL,
  FEED_DATE       DATE          NOT NULL,
  RAW_TEXT        STRING,                   -- parsed with TRY_PARSE_JSON in SILVER.V_REDEMPTION_FLAT
  LOADED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;
