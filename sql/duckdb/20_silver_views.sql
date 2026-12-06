-- SILVER.V_MEMBER_CLEANSED: Bronze detail rows → typed, standardised, derived and flagged (FR-3..FR-5).
-- No storage: SP_STAGE_MEMBERS writes the run's rows to SILVER.STG_MEMBER.
-- Formats, lengths and the stale threshold come from config/ through the {{ }} macros.
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CLEANSED AS
WITH src AS (
    SELECT r.*,
           max(CASE WHEN r.RECORD_TYPE = 'H' THEN r.FIELD_COUNT END)
               OVER (PARTITION BY r.RUN_ID, r.SOURCE_FILE)                    AS HEADER_FIELD_COUNT
    FROM BRONZE.MEMBER_PROFILE_RAW r
),
s AS (                                   -- trimmed strings; '' and 'NULL' become NULL
    SELECT RUN_ID, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, RAW_LINE, FIELD_COUNT, HEADER_FIELD_COUNT,
           {{ CLEAN(MEMBER_NAME) }}      AS MEMBER_NAME_S,
           {{ CLEAN(MEMBER_ID) }}        AS MEMBER_ID_S,
           {{ CLEAN(ENROLLMENT_DATE) }}  AS ENROLLMENT_DATE_S,
           {{ CLEAN(LAST_FLIGHT_DATE) }} AS LAST_FLIGHT_DATE_S,
           {{ CLEAN(TIER_CODE) }}        AS TIER_CODE_S,
           {{ CLEAN(AGENT_NAME) }}       AS AGENT_NAME_S,
           {{ CLEAN(STATE) }}            AS STATE_S,
           upper({{ CLEAN(COUNTRY) }})   AS COUNTRY_S,
           {{ CLEAN(POST_CODE) }}        AS POST_CODE_S,
           {{ CLEAN(DOB) }}              AS DOB_S,
           {{ CLEAN(IS_ACTIVE) }}        AS IS_ACTIVE_S
    FROM src
    WHERE RECORD_TYPE = 'D'
),
typed AS (
    SELECT s.*,
           MEMBER_ID_S                                                        AS MEMBER_ID,
           MEMBER_NAME_S                                                      AS MEMBER_NAME,
           {{ TO_DATE(ENROLLMENT_DATE_S, ENROLLMENT_DATE) }}                  AS ENROLLMENT_DATE,
           {{ TO_DATE(LAST_FLIGHT_DATE_S, LAST_FLIGHT_DATE) }}                AS LAST_FLIGHT_DATE,
           upper({{ FIT(TIER_CODE_S, TIER_CODE) }})                           AS TIER_CODE,
           {{ FIT(AGENT_NAME_S, AGENT_NAME) }}                                AS AGENT_NAME,
           upper({{ FIT(STATE_S, STATE) }})                                   AS STATE,
           COUNTRY_S                                                          AS COUNTRY_RAW,
           c.COUNTRY_CODE                                                     AS COUNTRY_CODE,
           {{ FIT(POST_CODE_S, POST_CODE) }}                                  AS POST_CODE,
           regexp_full_match(DOB_S, '[0-9]{7}')                               AS DOB_REPAIRED,
           {{ TO_DATE(CASE WHEN length(DOB_S) = 7 THEN '0' || DOB_S ELSE DOB_S END, DOB) }} AS DOB,
           upper({{ FIT(IS_ACTIVE_S, IS_ACTIVE) }})                           AS IS_ACTIVE,
           coalesce(NOT c.IS_ENABLED, FALSE)                                  AS IS_HELD,
           {{ DIGITS_ONLY(MEMBER_ID_S) }}                                     AS MEMBER_ID_IS_DIGITS
    FROM s
    LEFT JOIN CTL.COUNTRY_CONTROL c ON list_contains(c.ALIASES, s.COUNTRY_S)
),
derived AS (
    SELECT typed.*,
           {{ AGE(DOB, FEED_DATE) }}                                          AS AGE,              -- FR-4
           {{ DAYS(LAST_FLIGHT_DATE, FEED_DATE) }}                            AS DAYS_SINCE_LAST_FLIGHT,
           {{ STALE(LAST_FLIGHT_DATE, FEED_DATE) }}                           AS STALE_MEMBER,     -- FR-5
           md5(concat_ws('|', coalesce(MEMBER_NAME, ''), coalesce(CAST(ENROLLMENT_DATE AS VARCHAR), ''),
                         coalesce(CAST(LAST_FLIGHT_DATE AS VARCHAR), ''), coalesce(TIER_CODE, ''),
                         coalesce(AGENT_NAME, ''), coalesce(STATE, ''), coalesce(COUNTRY_CODE, ''),
                         coalesce(POST_CODE, ''), coalesce(CAST(DOB AS VARCHAR), ''),
                         coalesce(IS_ACTIVE, '')))                            AS RECORD_HASH
    FROM typed
)
SELECT derived.*,
       {{ member_reject_reason }}                                             AS DQ_REJECT_REASON,
       {{ member_warnings }}                                                  AS DQ_WARNINGS
FROM derived;

-- SILVER.V_MEMBER_CURRENT: exactly one row per member (DQ-6). AGE and STALE_MEMBER are recomputed as of
-- CTL.AS_OF so the current state never shows a value that was only true on the day the version arrived.
-- PREVIOUS_COUNTRY_CODE = the country the member last moved from (NULL if never moved).
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CURRENT AS
WITH moves AS (
    SELECT h.*, lag(COUNTRY_CODE) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM) AS PREV_VERSION_COUNTRY
    FROM SILVER.MEMBER_HISTORY h
),
last_move AS (
    SELECT *,
           last_value(CASE WHEN PREV_VERSION_COUNTRY <> COUNTRY_CODE THEN PREV_VERSION_COUNTRY END IGNORE NULLS)
               OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM
                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)                  AS PREVIOUS_COUNTRY_CODE
    FROM moves
)
SELECT m.MEMBER_ID, m.MEMBER_NAME, m.ENROLLMENT_DATE, m.LAST_FLIGHT_DATE, m.TIER_CODE, m.AGENT_NAME, m.STATE,
       m.COUNTRY_CODE, m.POST_CODE, m.DOB, m.IS_ACTIVE,
       {{ AGE(m.DOB, a.AS_OF_DATE) }}                          AS AGE,
       {{ DAYS(m.LAST_FLIGHT_DATE, a.AS_OF_DATE) }}            AS DAYS_SINCE_LAST_FLIGHT,
       {{ STALE(m.LAST_FLIGHT_DATE, a.AS_OF_DATE) }}           AS STALE_MEMBER,
       m.PREVIOUS_COUNTRY_CODE, m.VALID_FROM, m.RECORD_HASH, m.DQ_WARNINGS, m.SOURCE_FILE, m.SOURCE_LINE_NO,
       m.FEED_DATE, m.LAST_RUN_ID, a.AS_OF_DATE
FROM last_move m
CROSS JOIN CTL.AS_OF a
WHERE m.IS_CURRENT;
