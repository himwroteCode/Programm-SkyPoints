-- SILVER.V_REDEMPTION_FLAT: one row per redemption (FR-8), DuckDB's equivalent of LATERAL FLATTEN.
-- A member object with an empty or missing list gives no row; a malformed object gives one row, so the
-- gate can reject it (DQ-20).
CREATE OR REPLACE VIEW SILVER.V_REDEMPTION_FLAT AS
WITH obj AS (
    SELECT r.RUN_ID, r.SOURCE_FILE, r.SOURCE_LINE_NO, r.FEED_DATE, r.RAW_TEXT,
           r.PAYLOAD IS NOT NULL                                                     AS PAYLOAD_OK,
           nullif(trim(r.PAYLOAD ->> 'member_id'), '')                               AS MEMBER_ID,
           {{ PARSE_DATE(r.PAYLOAD ->> 'feed_date', YYYYMMDD) }}                      AS PAYLOAD_FEED_DATE,
           CASE WHEN json_type(r.PAYLOAD -> 'redemptions') = 'ARRAY'
                THEN CAST(r.PAYLOAD -> 'redemptions' AS JSON[]) ELSE CAST([] AS JSON[]) END AS ITEMS
    FROM BRONZE.REDEMPTION_RAW r
),
items AS (
    SELECT o.* EXCLUDE (ITEMS), i.ITEM_NO, o.ITEMS[i.ITEM_NO] AS ITEM
    FROM obj o, LATERAL (SELECT unnest(generate_series(1, len(o.ITEMS))) AS ITEM_NO) i
    UNION ALL
    SELECT o.* EXCLUDE (ITEMS), NULL AS ITEM_NO, CAST(NULL AS JSON) AS ITEM
    FROM obj o
    WHERE NOT o.PAYLOAD_OK
),
typed AS (
    SELECT RUN_ID, SOURCE_FILE, SOURCE_LINE_NO, ITEM_NO, FEED_DATE, PAYLOAD_OK, PAYLOAD_FEED_DATE, MEMBER_ID,
           coalesce(CAST(ITEM AS VARCHAR), RAW_TEXT)                                 AS RAW_RECORD,
           nullif(trim(ITEM ->> 'txn_id'), '')                                       AS TXN_ID,
           {{ PARSE_DATE(ITEM ->> 'txn_date', YYYYMMDD) }}                            AS TXN_DATE,
           nullif(trim(ITEM ->> 'partner'), '')                                      AS PARTNER,
           TRY_CAST(ITEM ->> 'miles_redeemed' AS BIGINT)                             AS MILES_REDEEMED,
           upper(nullif(trim(ITEM ->> 'status'), ''))                                AS STATUS
    FROM items
)
SELECT typed.*,
       {{ redemption_reject_reason }}                                                AS DQ_REJECT_REASON,
       {{ redemption_warnings }}                                                     AS DQ_WARNINGS
FROM typed;
