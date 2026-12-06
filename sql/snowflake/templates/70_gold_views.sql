-- GOLD views (no storage): history with country moves (FR-6) and redemptions joined to members (FR-9).
-- The per-country views GOLD.V_<COUNTRY> are created with the tables by SP_ONBOARD_COUNTRY_TABLES.
USE SCHEMA SKYPOINTS.GOLD;

CREATE OR REPLACE VIEW V_MEMBER_HISTORY AS
SELECT MEMBER_ID, MEMBER_NAME, COUNTRY_CODE, TIER_CODE, IS_ACTIVE, LAST_FLIGHT_DATE, STALE_MEMBER,
       VALID_FROM, VALID_TO, IS_CURRENT,
       LAG(COUNTRY_CODE) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM)                      AS PREVIOUS_COUNTRY_CODE,
       COALESCE(COUNTRY_CODE <> LAG(COUNTRY_CODE) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM), FALSE)
                                                                                              AS IS_COUNTRY_MOVE
FROM SKYPOINTS.SILVER.MEMBER_HISTORY;

-- Joined on Silver (one place per member), so a member who moved is attributed correctly with one join:
-- COUNTRY_CODE = current country, COUNTRY_AT_TXN = country of the version valid on TXN_DATE.
CREATE OR REPLACE VIEW VW_MEMBER_REDEMPTIONS AS
WITH versions AS (
  SELECT MEMBER_ID, COUNTRY_CODE, VALID_TO,
         IFF(ROW_NUMBER() OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM) = 1, '0001-01-01'::DATE, VALID_FROM)
                                                                                              AS EFFECTIVE_FROM
  FROM SKYPOINTS.SILVER.MEMBER_HISTORY
)
SELECT r.TXN_ID, r.MEMBER_ID, r.TXN_DATE, r.PARTNER, r.MILES_REDEEMED, r.STATUS, r.FEED_DATE,
       m.MEMBER_NAME, m.TIER_CODE, m.COUNTRY_CODE,
       h.COUNTRY_CODE                                                                         AS COUNTRY_AT_TXN,
       m.MEMBER_ID IS NULL                                                                    AS IS_ORPHAN
FROM SKYPOINTS.SILVER.REDEMPTION r
LEFT JOIN SKYPOINTS.SILVER.V_MEMBER_CURRENT m ON m.MEMBER_ID = r.MEMBER_ID
LEFT JOIN versions h
       ON h.MEMBER_ID = r.MEMBER_ID
      AND r.TXN_DATE >= h.EFFECTIVE_FROM
      AND (r.TXN_DATE < h.VALID_TO OR h.VALID_TO IS NULL);
