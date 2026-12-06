-- Invariants: each check returns the rows that break it, so an empty result means it holds.
-- Run by the pipeline inside the publish transaction (a failure rolls the run back) and by pytest after every
-- scenario, so a test and a production check can never disagree. Format: "-- check: <LAYER> <name>".

-- check: SILVER DQ-6 one current version per member
SELECT MEMBER_ID FROM SILVER.MEMBER_HISTORY
GROUP BY MEMBER_ID HAVING count(*) FILTER (WHERE IS_CURRENT) <> 1;

-- check: SILVER DQ-6 versions are contiguous
SELECT MEMBER_ID, VALID_FROM FROM (
    SELECT MEMBER_ID, VALID_FROM, VALID_TO, IS_CURRENT,
           lead(VALID_FROM) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM) AS NEXT_FROM
    FROM SILVER.MEMBER_HISTORY
) h
WHERE VALID_TO IS DISTINCT FROM NEXT_FROM          -- each version ends where the next one starts (no gap/overlap)
   OR VALID_FROM >= VALID_TO
   OR IS_CURRENT <> (VALID_TO IS NULL);

-- check: GOLD DQ-6 one row per member across Gold
SELECT MEMBER_ID FROM ({{ gold_union }}) g
GROUP BY MEMBER_ID HAVING count(*) > 1;

-- check: GOLD DQ-36 Gold equals the current members of each country
(SELECT g.MEMBER_ID, g.TABLE_COUNTRY FROM ({{ gold_union }}) g
 EXCEPT
 SELECT c.MEMBER_ID, c.COUNTRY_CODE FROM SILVER.V_MEMBER_CURRENT c)
UNION ALL
(SELECT c.MEMBER_ID, c.COUNTRY_CODE FROM SILVER.V_MEMBER_CURRENT c
 JOIN CTL.COUNTRY_CONTROL cc ON cc.COUNTRY_CODE = c.COUNTRY_CODE AND cc.IS_ENABLED
 EXCEPT
 SELECT g.MEMBER_ID, g.TABLE_COUNTRY FROM ({{ gold_union }}) g);

-- check: GOLD DQ-38 Age and Stale are current as of CTL.AS_OF
SELECT g.MEMBER_ID FROM ({{ gold_union }}) g CROSS JOIN CTL.AS_OF a
WHERE g.AGE IS DISTINCT FROM {{ AGE(g.DOB, a.AS_OF_DATE) }}
   OR g.STALE_MEMBER IS DISTINCT FROM {{ STALE(g.LAST_FLIGHT_DATE, a.AS_OF_DATE) }};

-- check: GOLD DQ-39 every table's flow balances
SELECT RUN_ID, TABLE_NAME FROM CTL.TABLE_STATS WHERE NOT FLOW_BALANCED;
