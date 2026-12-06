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
