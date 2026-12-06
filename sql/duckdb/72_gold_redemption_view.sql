-- GOLD.VW_MEMBER_REDEMPTIONS (FR-9): redemptions joined back to the member profile in Silver, one place per
-- member, so a member who moved is attributed correctly with one join.
--   COUNTRY_CODE    the member's current country
--   COUNTRY_AT_TXN  the country of the version valid on TXN_DATE (the first version also covers earlier dates)
--   IS_ORPHAN       no member profile yet (DQ-24); resolves itself when the member arrives
CREATE OR REPLACE VIEW GOLD.VW_MEMBER_REDEMPTIONS AS
WITH versions AS (
    SELECT MEMBER_ID, COUNTRY_CODE, VALID_TO,
           CASE WHEN row_number() OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM) = 1
                THEN DATE '0001-01-01' ELSE VALID_FROM END                     AS EFFECTIVE_FROM
    FROM SILVER.MEMBER_HISTORY
)
SELECT r.TXN_ID, r.MEMBER_ID, r.TXN_DATE, r.PARTNER, r.MILES_REDEEMED, r.STATUS, r.FEED_DATE,
       m.MEMBER_NAME, m.TIER_CODE, m.COUNTRY_CODE,
       h.COUNTRY_CODE                                                           AS COUNTRY_AT_TXN,
       m.MEMBER_ID IS NULL                                                      AS IS_ORPHAN
FROM SILVER.REDEMPTION r
LEFT JOIN SILVER.V_MEMBER_CURRENT m ON m.MEMBER_ID = r.MEMBER_ID
LEFT JOIN versions h
       ON h.MEMBER_ID = r.MEMBER_ID
      AND r.TXN_DATE >= h.EFFECTIVE_FROM
      AND (r.TXN_DATE < h.VALID_TO OR h.VALID_TO IS NULL);
