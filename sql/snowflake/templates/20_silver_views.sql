-- SILVER views (FR-3..FR-5, FR-8, FR-21). Template: {{ }} placeholders are filled from config/ (formats,
-- lengths, the stale threshold, the DQ rule catalogue) by `skypoints sql render`.
USE SCHEMA SKYPOINTS.SILVER;

-- Bronze member lines → typed, standardised, derived and flagged. Columns are mapped by header name
-- (CTL.COLUMN_SPEC.HEADER_ALIASES), not by position, so a file with or without Post_Code parses the same way.
CREATE OR REPLACE VIEW V_MEMBER_CLEANSED AS
WITH lines AS (
  SELECT r.*, SPLIT(r.RAW_LINE, '|') AS FIELDS, ARRAY_SIZE(SPLIT(r.RAW_LINE, '|')) - 2 AS FIELD_COUNT
  FROM SKYPOINTS.BRONZE.MEMBER_PROFILE_RAW r
),
header_pos AS (                          -- per file: spec column name -> index in FIELDS
  SELECT h.RUN_ID, h.SOURCE_FILE, h.FIELD_COUNT AS HEADER_FIELD_COUNT,
         OBJECT_AGG(cs.COLUMN_NAME, f.INDEX::VARIANT) AS POS
  FROM lines h,
       LATERAL FLATTEN(input => h.FIELDS) f,
       SKYPOINTS.CTL.COLUMN_SPEC cs
  WHERE h.RECORD_TYPE = 'H'
    AND cs.FEED_TYPE = 'MEMBER'
    AND ARRAY_CONTAINS(REGEXP_REPLACE(UPPER(TRIM(f.VALUE::STRING)), '[ _]', '')::VARIANT, cs.HEADER_ALIASES)
  GROUP BY h.RUN_ID, h.SOURCE_FILE, h.FIELD_COUNT
),
raw AS (
  SELECT d.RUN_ID, d.SOURCE_FILE, d.SOURCE_LINE_NO, d.FEED_DATE, d.RAW_LINE, d.FIELD_COUNT, p.HEADER_FIELD_COUNT,
         GET(d.FIELDS, p.POS:MEMBER_NAME::INT)::STRING      AS MEMBER_NAME,
         GET(d.FIELDS, p.POS:MEMBER_ID::INT)::STRING        AS MEMBER_ID,
         GET(d.FIELDS, p.POS:ENROLLMENT_DATE::INT)::STRING  AS ENROLLMENT_DATE,
         GET(d.FIELDS, p.POS:LAST_FLIGHT_DATE::INT)::STRING AS LAST_FLIGHT_DATE,
         GET(d.FIELDS, p.POS:TIER_CODE::INT)::STRING        AS TIER_CODE,
         GET(d.FIELDS, p.POS:AGENT_NAME::INT)::STRING       AS AGENT_NAME,
         GET(d.FIELDS, p.POS:STATE::INT)::STRING            AS STATE,
         GET(d.FIELDS, p.POS:COUNTRY::INT)::STRING          AS COUNTRY,
         GET(d.FIELDS, p.POS:POST_CODE::INT)::STRING        AS POST_CODE,
         GET(d.FIELDS, p.POS:DOB::INT)::STRING              AS DOB,
         GET(d.FIELDS, p.POS:IS_ACTIVE::INT)::STRING        AS IS_ACTIVE
  FROM lines d
  JOIN header_pos p ON p.RUN_ID = d.RUN_ID AND p.SOURCE_FILE = d.SOURCE_FILE
  WHERE d.RECORD_TYPE = 'D'
),
s AS (                                   -- trimmed strings; '' and 'NULL' become NULL
  SELECT RUN_ID, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, RAW_LINE, FIELD_COUNT, HEADER_FIELD_COUNT,
         {{ CLEAN(MEMBER_NAME) }}                                                         AS MEMBER_NAME_S,
         {{ CLEAN(MEMBER_ID) }}                                                           AS MEMBER_ID_S,
         {{ CLEAN(ENROLLMENT_DATE) }}                                                     AS ENROLLMENT_DATE_S,
         {{ CLEAN(LAST_FLIGHT_DATE) }}                                                    AS LAST_FLIGHT_DATE_S,
         {{ CLEAN(TIER_CODE) }}                                                           AS TIER_CODE_S,
         {{ CLEAN(AGENT_NAME) }}                                                          AS AGENT_NAME_S,
         {{ CLEAN(STATE) }}                                                               AS STATE_S,
         UPPER({{ CLEAN(COUNTRY) }})                                                      AS COUNTRY_S,
         {{ CLEAN(POST_CODE) }}                                                           AS POST_CODE_S,
         {{ CLEAN(DOB) }}                                                                 AS DOB_S,
         {{ CLEAN(IS_ACTIVE) }}                                                           AS IS_ACTIVE_S
  FROM raw
),
typed AS (
  SELECT s.*,
         MEMBER_ID_S                                                                       AS MEMBER_ID,
         MEMBER_NAME_S                                                                     AS MEMBER_NAME,
         {{ TO_DATE(ENROLLMENT_DATE_S, ENROLLMENT_DATE) }}                                  AS ENROLLMENT_DATE,
         {{ TO_DATE(LAST_FLIGHT_DATE_S, LAST_FLIGHT_DATE) }}                                AS LAST_FLIGHT_DATE,
         UPPER({{ FIT(TIER_CODE_S, TIER_CODE) }})                                           AS TIER_CODE,
         {{ FIT(AGENT_NAME_S, AGENT_NAME) }}                                                AS AGENT_NAME,
         UPPER({{ FIT(STATE_S, STATE) }})                                                   AS STATE,
         COUNTRY_S                                                                         AS COUNTRY_RAW,
         c.COUNTRY_CODE                                                                    AS COUNTRY_CODE,
         {{ FIT(POST_CODE_S, POST_CODE) }}                                                  AS POST_CODE,
         REGEXP_LIKE(DOB_S, '[0-9]{7}')                                                    AS DOB_REPAIRED,
         {{ TO_DATE(CASE WHEN LENGTH(DOB_S) = 7 THEN '0' || DOB_S ELSE DOB_S END, DOB) }}   AS DOB,
         UPPER({{ FIT(IS_ACTIVE_S, IS_ACTIVE) }})                                           AS IS_ACTIVE,
         COALESCE(NOT c.IS_ENABLED, FALSE)                                                 AS IS_HELD,
         {{ DIGITS_ONLY(MEMBER_ID_S) }}                                                     AS MEMBER_ID_IS_DIGITS
  FROM s
  LEFT JOIN SKYPOINTS.CTL.COUNTRY_CONTROL c ON ARRAY_CONTAINS(s.COUNTRY_S::VARIANT, c.ALIASES)
),
derived AS (
  SELECT typed.*,
         {{ AGE(DOB, FEED_DATE) }}                                                          AS AGE,              -- FR-4
         {{ DAYS(LAST_FLIGHT_DATE, FEED_DATE) }}                                            AS DAYS_SINCE_LAST_FLIGHT,
         {{ STALE(LAST_FLIGHT_DATE, FEED_DATE) }}                                           AS STALE_MEMBER,     -- FR-5
         SHA2(CONCAT_WS('|', COALESCE(MEMBER_NAME, ''), COALESCE(ENROLLMENT_DATE::STRING, ''),
                        COALESCE(LAST_FLIGHT_DATE::STRING, ''), COALESCE(TIER_CODE, ''), COALESCE(AGENT_NAME, ''),
                        COALESCE(STATE, ''), COALESCE(COUNTRY_CODE, ''), COALESCE(POST_CODE, ''),
                        COALESCE(DOB::STRING, ''), COALESCE(IS_ACTIVE, '')))               AS RECORD_HASH       -- no Age/Stale
  FROM typed
)
SELECT derived.*,
       {{ member_reject_reason }}
       AS DQ_REJECT_REASON,
       {{ member_warnings }}
       AS DQ_WARNINGS
FROM derived;

-- Current version per member, Age and Stale as of CTL.AS_OF (FR-21), and where the member last moved from.
CREATE OR REPLACE VIEW V_MEMBER_CURRENT AS
WITH moves AS (
  SELECT h.*, LAG(COUNTRY_CODE) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM) AS PREV_VERSION_COUNTRY
  FROM MEMBER_HISTORY h
),
last_move AS (
  SELECT *,
         LAST_VALUE(IFF(PREV_VERSION_COUNTRY <> COUNTRY_CODE, PREV_VERSION_COUNTRY, NULL)) IGNORE NULLS
           OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                                                                                           AS PREVIOUS_COUNTRY_CODE
  FROM moves
)
SELECT m.MEMBER_ID, m.MEMBER_NAME, m.ENROLLMENT_DATE, m.LAST_FLIGHT_DATE, m.TIER_CODE, m.AGENT_NAME, m.STATE,
       m.COUNTRY_CODE, m.POST_CODE, m.DOB, m.IS_ACTIVE,
       {{ AGE(m.DOB, a.AS_OF_DATE) }}                                                       AS AGE,
       {{ DAYS(m.LAST_FLIGHT_DATE, a.AS_OF_DATE) }}                                         AS DAYS_SINCE_LAST_FLIGHT,
       {{ STALE(m.LAST_FLIGHT_DATE, a.AS_OF_DATE) }}                                        AS STALE_MEMBER,
       m.PREVIOUS_COUNTRY_CODE, m.VALID_FROM, m.RECORD_HASH, m.DQ_WARNINGS, m.SOURCE_FILE, m.SOURCE_LINE_NO,
       m.FEED_DATE, m.LAST_RUN_ID, a.AS_OF_DATE
FROM last_move m
CROSS JOIN SKYPOINTS.CTL.AS_OF a
WHERE m.IS_CURRENT;

-- One row per redemption (FR-8): LATERAL FLATTEN over the redemptions array. A member object with an empty or
-- missing list gives no row; a line that is not a JSON object gives one row so the gate rejects it (DQ-20).
CREATE OR REPLACE VIEW V_REDEMPTION_FLAT AS
WITH obj AS (
  SELECT r.RUN_ID, r.SOURCE_FILE, r.SOURCE_LINE_NO, r.FEED_DATE, r.RAW_TEXT,
         TRY_PARSE_JSON(r.RAW_TEXT) AS PAYLOAD
  FROM SKYPOINTS.BRONZE.REDEMPTION_RAW r
),
items AS (
  SELECT o.RUN_ID, o.SOURCE_FILE, o.SOURCE_LINE_NO, o.FEED_DATE, o.RAW_TEXT, o.PAYLOAD,
         f.INDEX + 1 AS ITEM_NO, f.VALUE AS ITEM
  FROM obj o, LATERAL FLATTEN(input => o.PAYLOAD:redemptions) f
  WHERE IS_OBJECT(o.PAYLOAD)
  UNION ALL
  SELECT o.RUN_ID, o.SOURCE_FILE, o.SOURCE_LINE_NO, o.FEED_DATE, o.RAW_TEXT, NULL, NULL, NULL
  FROM obj o
  WHERE o.PAYLOAD IS NULL OR NOT IS_OBJECT(o.PAYLOAD)
),
typed AS (
  SELECT RUN_ID, SOURCE_FILE, SOURCE_LINE_NO, ITEM_NO, FEED_DATE,
         PAYLOAD IS NOT NULL                                                               AS PAYLOAD_OK,
         {{ PARSE_DATE(PAYLOAD:feed_date::STRING, YYYYMMDD) }}                              AS PAYLOAD_FEED_DATE,
         NULLIF(TRIM(PAYLOAD:member_id::STRING), '')                                       AS MEMBER_ID,
         COALESCE(TO_JSON(ITEM), RAW_TEXT)                                                 AS RAW_RECORD,
         NULLIF(TRIM(ITEM:txn_id::STRING), '')                                             AS TXN_ID,
         {{ PARSE_DATE(ITEM:txn_date::STRING, YYYYMMDD) }}                                  AS TXN_DATE,
         NULLIF(TRIM(ITEM:partner::STRING), '')                                            AS PARTNER,
         TRY_TO_NUMBER(ITEM:miles_redeemed::STRING)                                        AS MILES_REDEEMED,
         UPPER(NULLIF(TRIM(ITEM:status::STRING), ''))                                      AS STATUS
  FROM items
)
SELECT typed.*,
       {{ redemption_reject_reason }}
       AS DQ_REJECT_REASON,
       {{ redemption_warnings }}
       AS DQ_WARNINGS
FROM typed;
