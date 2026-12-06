-- Medallion layers + control schema (ADR-013). DuckDB has no transient tables or Time Travel;
-- retention settings live in the Snowflake version of this file.
CREATE SCHEMA IF NOT EXISTS BRONZE;
CREATE SCHEMA IF NOT EXISTS SILVER;
CREATE SCHEMA IF NOT EXISTS GOLD;
CREATE SCHEMA IF NOT EXISTS CTL;
