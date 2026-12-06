-- GOLD views (no storage). V_<COUNTRY>: the zero-storage alternative to each country table (ADR-002).
-- Rendered once per country with {{ view }} and {{ country_code }}.
CREATE OR REPLACE VIEW GOLD.{{ view }} AS
SELECT * FROM SILVER.V_MEMBER_CURRENT WHERE COUNTRY_CODE = '{{ country_code }}';
