# Snowflake reference SQL

The production version of the pipeline. Every file here is **generated** by `skypoints sql render` from
`templates/` and `config/` (countries, column spec, formats, lengths, the 90-day threshold and the DQ rule
catalogue), the same config that renders the DuckDB SQL in `../duckdb/`. A unit test fails if a file here is out
of step with its template or with config, so the two dialects cannot disagree on a business rule.

| File | What it holds |
|---|---|
| `00_schemas.sql` | Database, warehouse, schemas with their Time Travel (transient Bronze) |
| `01_bronze.sql` | Storage integration, external stage on Azure Blob, line file format, Bronze tables |
| `02_silver.sql` | `STG_MEMBER` (transient), `MEMBER_HISTORY` (SCD2), `REDEMPTION`, `REJECTS` |
| `03_ctl.sql` | Control tables: countries, column spec, rules, results, as-of date, runs, file registry, stats |
| `05_gold.sql` | Gold country table template |
| `06_seed_config.sql` | Seed rows for countries, column spec and rule catalogue (from `config/`) |
| `10_load_bronze.sql` | `SP_LOAD_FEED`: register files by MD5, skip duplicates, batch `COPY INTO` |
| `20_silver_views.sql` | `V_MEMBER_CLEANSED` (header-driven split, typing, Age, Stale, DQ flags), `V_MEMBER_CURRENT`, `V_REDEMPTION_FLAT` (`LATERAL FLATTEN`) |
| `25_stage_members.sql` | `SP_STAGE_MEMBERS`: `INSERT OVERWRITE` into `STG_MEMBER` |
| `30_dq.sql` | `SP_DQ_GATE`: DOB profile, rejects, rule results, set rules, reject threshold |
| `40_merge_silver.sql` | `SP_MERGE_SILVER_MEMBERS` (SCD2 MERGE, as-of date), `SP_MERGE_SILVER_REDEMPTIONS` |
| `50_publish_gold.sql` | `SP_ONBOARD_COUNTRY_TABLES`, `SP_PUBLISH_GOLD` (one transaction, rolled back on a failed invariant), `SP_REFRESH_DERIVED` |
| `55_invariants.sql` | `SP_CHECK_INVARIANTS`: DQ-6, DQ-36, DQ-38, DQ-39 |
| `70_gold_views.sql` | `V_MEMBER_HISTORY`, `VW_MEMBER_REDEMPTIONS` |
| `90_tasks.sql` | Tasks DAG: root (CRON safety net), loads, stage, DQ gate, Silver merges, Gold publish, ageing refresh, finalizer |

Deployment order: files in name order, then `CALL SKYPOINTS.GOLD.SP_ONBOARD_COUNTRY_TABLES();`, then resume
the task graph.

**Status.** The logic is the one exercised by the DuckDB test suite; the Snowflake files themselves have not been
run against a Snowflake account. The parts with no DuckDB counterpart are untested: the storage integration and
stage, `COPY INTO` with `METADATA$` columns and the `DIRECTORY` table, header mapping with `FLATTEN` and
`OBJECT_AGG`, Snowflake Scripting procedures (cursors, `EXECUTE IMMEDIATE`, `RESULT_SCAN`, transactions) and the
task graph. Designed but not written here: event-driven start (ADR-012), load modes and dry run (ADR-006),
snapshots and retention jobs (ADR-009), notifications (ADR-011) and the reject lifecycle (ADR-014).
