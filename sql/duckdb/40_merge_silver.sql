-- SP_MERGE_SILVER_MEMBERS (FR-6): one SCD2 MERGE, the "union" pattern.
-- "Latest record wins" = latest LAST_FLIGHT_DATE, then latest FEED_DATE (A-2), folded into ORDER_KEY.
-- A row becomes a version only if it is newer than the member's current version and every earlier day of the
-- run, and its RECORD_HASH differs from the version before it.
MERGE INTO SILVER.MEMBER_HISTORY t
USING (
    WITH clean AS (
        SELECT *, {{ ORDER_KEY(LAST_FLIGHT_DATE, FEED_DATE) }} AS ORDER_KEY
        FROM SILVER.STG_MEMBER
        WHERE DQ_REJECT_REASON IS NULL AND NOT IS_HELD
    ),
    per_day AS (                -- dedup: latest record per member and feed date (DQ-7 counts these)
        SELECT * FROM clean
        QUALIFY row_number() OVER (PARTITION BY MEMBER_ID, FEED_DATE ORDER BY ORDER_KEY DESC, SOURCE_LINE_NO DESC) = 1
    ),
    with_cur AS (               -- the member's current Silver version is the starting point
        SELECT p.*, h.RECORD_HASH AS CUR_HASH, {{ ORDER_KEY(h.LAST_FLIGHT_DATE, h.FEED_DATE) }} AS CUR_KEY
        FROM per_day p
        LEFT JOIN SILVER.MEMBER_HISTORY h ON h.MEMBER_ID = p.MEMBER_ID AND h.IS_CURRENT
    ),
    newer AS (                  -- newer than the current version and than every earlier day in the run
        SELECT * FROM (
            SELECT *, max(ORDER_KEY) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE
                                          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS PREV_MAX
            FROM with_cur
        ) x
        WHERE ORDER_KEY > coalesce(CUR_KEY, '') AND ORDER_KEY > coalesce(PREV_MAX, '')
    ),
    changed AS (                -- something other than the derived columns changed
        SELECT * FROM (
            SELECT *, coalesce(lag(RECORD_HASH) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE), CUR_HASH) AS PREV_HASH
            FROM newer
        ) x
        WHERE RECORD_HASH IS DISTINCT FROM PREV_HASH
    ),
    versions AS (
        SELECT *,
               lead(FEED_DATE) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE) AS NEXT_FROM,
               row_number()    OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE) AS VERSION_SEQ
        FROM changed
    )
    -- a) one row per changed member that has a current version: closes it (merge key = MEMBER_ID)
    SELECT MEMBER_ID AS MERGE_KEY, v.* FROM versions v WHERE VERSION_SEQ = 1 AND CUR_HASH IS NOT NULL
    UNION ALL
    -- b) every new version: inserted (a NULL merge key never matches)
    SELECT NULL AS MERGE_KEY, v.* FROM versions v
) s
ON t.MEMBER_ID = s.MERGE_KEY AND t.IS_CURRENT
WHEN MATCHED THEN UPDATE SET
    VALID_TO = s.FEED_DATE, IS_CURRENT = FALSE, CLOSED_BY_RUN_ID = $run_id, UPDATED_AT = current_timestamp
WHEN NOT MATCHED THEN INSERT (
    MEMBER_ID, MEMBER_NAME, ENROLLMENT_DATE, LAST_FLIGHT_DATE, TIER_CODE, AGENT_NAME, STATE, COUNTRY_CODE,
    POST_CODE, DOB, IS_ACTIVE, AGE, STALE_MEMBER, DAYS_SINCE_LAST_FLIGHT, DQ_WARNINGS, RECORD_HASH,
    VALID_FROM, VALID_TO, IS_CURRENT, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, LAST_RUN_ID, UPDATED_AT
) VALUES (
    s.MEMBER_ID, s.MEMBER_NAME, s.ENROLLMENT_DATE, s.LAST_FLIGHT_DATE, s.TIER_CODE, s.AGENT_NAME, s.STATE,
    s.COUNTRY_CODE, s.POST_CODE, s.DOB, s.IS_ACTIVE, s.AGE, s.STALE_MEMBER, s.DAYS_SINCE_LAST_FLIGHT,
    s.DQ_WARNINGS, s.RECORD_HASH, s.FEED_DATE, s.NEXT_FROM, s.NEXT_FROM IS NULL, s.SOURCE_FILE,
    s.SOURCE_LINE_NO, s.FEED_DATE, $run_id, current_timestamp
);

-- Move the as-of date forward (never backwards) to the latest feed date staged by this run (FR-21).
UPDATE CTL.AS_OF
SET AS_OF_DATE = (SELECT max(d) FROM (SELECT AS_OF_DATE AS d UNION ALL SELECT max(FEED_DATE) FROM SILVER.STG_MEMBER) x),
    UPDATED_BY_RUN_ID = $run_id,
    UPDATED_AT = current_timestamp
WHERE EXISTS (SELECT 1 FROM SILVER.STG_MEMBER);
