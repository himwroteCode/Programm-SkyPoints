# SkyPoints Member Data Pipeline

A scalable ELT pipeline for the SkyPoints airline loyalty program. It ingests a daily pipe-delimited **member profile** file and a daily **JSON redemption** feed, validates them, derives **Age** and **Stale_Member**, routes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a table that joins back to members.

> Status: **core flow built and tested** on DuckDB (140 tests, 94% line coverage), with the Snowflake version rendered from the same config. What is built and what stays design-only is listed under [Built vs designed](#built-vs-designed).

## Documents

| Doc | What it answers |
|---|---|
| [BRD.md](docs/BRD.md) | Why: business problem, objectives, rules, scope |
| [PRD.md](docs/PRD.md) | What and how: architecture, data model, requirements with acceptance criteria, DQ rules, milestones |
| [QUESTIONS.md](docs/QUESTIONS.md) | Assumptions, gray areas, data issues found, open questions for stakeholders |
| [DECISIONS.md](docs/DECISIONS.md) | Architecture decisions (ADR-001 Snowflake + DuckDB, ADR-002 country tables, ADR-003 batch COPY INTO, ADR-004 Azure Blob landing, ADR-005 Snowflake Tasks, ADR-006 to ADR-011 operability: load modes, control tables, country control, retention, sizing, notifications; ADR-012 event-driven start; ADR-013 medallion layers with SCD2 history; ADR-014 data quality framework, table statistics and reject lifecycle; ADR-015 build choices for the local runtime and the Snowflake reference) |
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | Proposed architecture diagram (SVG, editable draw.io and Mermaid) |
| [docs/diagrams/](docs/diagrams/) | Architecture diagram sources (draw.io, Mermaid, SVG) |

## Architecture at a glance

![Proposed architecture](docs/diagrams/architecture.svg)


```
 members_YYYYMMDD_*.txt ─┐   BRONZE        SILVER                                       GOLD
                         ├─► (as-is,  ─► STG_MEMBER ──────► DQ gate ─► one SCD2 MERGE ─► GOLD.TABLE_INDIA, GOLD.TABLE_USA, ...
 redemptions_*.json ─────┘   transient,  (typed, Age,        │          MEMBER_HISTORY     (one per CTL.COUNTRY_CONTROL row,
                             TT 1 day)    Stale, flags)      ▼          V_MEMBER_CURRENT    enabled countries, TT 11 days)
                                                       SILVER.REJECTS   REDEMPTION       GOLD views: per country, V_MEMBER_HISTORY,
                                                                        (TT 7 days)      VW_MEMBER_REDEMPTIONS

 CTL: run requests + watermark, PIPELINE_RUN, STEP_LOG, TABLE_STATS, FILE_REGISTRY, COUNTRY_CONTROL, DQ rules + thresholds, alerts
      → one run summary email per run, immediate alerts for failures / missing files / overdue / cost
```

Key design choices (details in PRD §2–§3):
- **ELT in the warehouse**: set-based SQL scales to billions of rows; Python only orchestrates and validates config.
- **Azure Blob landing + Snowflake external stage**: files never pass through a server of ours; S3/GCS would only change the stage definition.
- **Snowflake for production, DuckDB locally**: same logic, two dialects. Tests and local runs work on a laptop with no cloud account.
- **Medallion layers**: Bronze (as received), Silver (cleansed, one SCD2 member history), Gold (country tables). A small transient staging table (`SILVER.STG_MEMBER`) is refilled on every run with Age and Stale_Member derived; there is no separate master, so each member version is stored once.
- **Bronze stores everything as strings**: one bad value never fails a billion-row load; bad rows are rejected later with a reason.
- **History in Silver, tables in Gold**: `SILVER.MEMBER_HISTORY` keeps every version (country moves included) and `V_MEMBER_CURRENT` gives one row per member; Gold country tables are loaded from it, with views ready as the zero-storage alternative. A member can never be in two country tables.
- **Incremental and idempotent**: file checksums in `CTL.FILE_REGISTRY`, MERGE everywhere, `as_of` = feed business date.
- **Operable**: one entry point `SP_RUN_LOAD` (INCREMENTAL / RANGE / FULL, dry run), run and step audit, rejects with thresholds, a per-country on/off switch, zero-copy snapshots with one-call rollback, and one run summary email per run plus immediate alerts for urgent events.
- **Data quality as a framework**: every rule is defined once (YAML catalogue rendered to SQL) and checked at file, row, set, cross-feed/cross-layer and run level; each run records rows per table and proves they add up (before + inserted − deleted = after); rejects are retried, replayed or sent back to the source by rule and cause, never reviewed row by row.
- **Config-driven countries**: a new valid ISO country gets its table created and registered in `CTL.COUNTRY_CONTROL` automatically; aliases like `AU`, `PHIL` and the on/off switch live there too.

## Scaling to billions of rows/day (production)

1. Source drops compressed, split files (100–250 MB each) into **Azure Blob Storage (ADLS Gen2)** under `/members/feed_date=YYYYMMDD/` and `/redemptions/feed_date=YYYYMMDD/`. Snowflake reads them through an **external stage** with a **storage integration** (no keys in SQL) ([DECISIONS.md](docs/DECISIONS.md) ADR-004).
2. **Event-driven start:** Azure Event Grid → Storage Queue → a Snowflake notification integration keeps the stage's directory table current; a triggered task starts the run as soon as both feeds' `_SUCCESS` markers land, with a CRON run at the cut-off as a safety net ([DECISIONS.md](docs/DECISIONS.md) ADR-012). The **Snowflake Tasks** DAG then runs one **batch `COPY INTO`** per `feed_date`, which loads all of the day's files in parallel into Bronze; already-loaded files are skipped. **Snowpipe** auto-ingest is the fallback if files ever arrive continuously ([DECISIONS.md](docs/DECISIONS.md) ADR-003).
3. Cleansing views, DQ and the Silver MERGE run as set-based SQL on a dedicated warehouse, resized up for RANGE/FULL runs and back down after (suspends when idle).
4. Every step reads only the run's `feed_date` partitions; large tables are **clustered** on `(COUNTRY_CODE, FEED_DATE)`.
5. **Retention follows recoverability**: Bronze is transient with 1 day of Time Travel (it reloads from the files in the stage), Silver keeps 7 days and Gold 11 on permanent tables, and a zero-copy snapshot is taken before every big reload.
6. The SCD2 MERGE and the Gold publish only touch members whose `RECORD_HASH` changed, so cost follows daily change volume, not history.
7. JSON lands as `VARIANT` and is flattened with `LATERAL FLATTEN`; no pre-parsing service needed.
8. Orchestrated by a **Snowflake Tasks DAG**, one run per `feed_date`: COPY tasks in parallel → DQ gate → Silver MERGE → Gold country tables, plus a finalizer task that always closes the run and alerts on failure. A failed DQ gate stops every downstream task. Re-run or backfill with `CALL SP_RUN_LOAD('RANGE', from, to)` (or `SP_RERUN('YYYYMMDD')`), preview with `dry_run => TRUE`; resume a failed run with `EXECUTE TASK T_ROOT_DAILY RETRY LAST` ([ARCHITECTURE.md](docs/ARCHITECTURE.md#orchestration-snowflake-tasks-dag)).

## Quick start

```bash
# Requirements: Python 3.10+ and uv (https://docs.astral.sh/uv/)
uv sync                      # install dependencies into .venv
uv run pytest                # all tests (make test also runs ruff and coverage)
uv run skypoints demo        # walkthrough on the sample feeds into ./skypoints.duckdb

# One run over your own files
uv run skypoints run --members data/sample/members_20240115_09000000.txt \
                     --redemptions data/sample/redemptions_20240115_09000000.json
uv run skypoints report      # runs, files, country tables, rejects and warnings by rule, moves, table stats
uv run skypoints reset       # delete the local database

uv run skypoints convert-excel data/sample/excel/AUS.xlsx --out aus_members.txt
uv run skypoints sql render  # regenerate sql/snowflake/ after changing config/ or a template
```

`make test`, `make demo` and `make reset` wrap the same commands where `make` is available. The feed date comes from
the file name (`members_YYYYMMDD_HHMMSSTT.txt`, `redemptions_YYYYMMDD_HHMMSSTT.json|ndjson`) or from `--feed-date`.

## Walkthrough on sample data

`uv run skypoints demo` runs four steps on a fresh database and prints what each one shows:

1. **Day 1, the specification sample** (`data/sample/members_20240115_*.txt` + the redemption JSON): one member in
   each of `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES` (from `PHIL`), `TABLE_CANADA`, `TABLE_AUSTRALIA` (from
   `AU`), each with `AGE` 38 and `STALE_MEMBER = 'Y'`; DQ-5 warnings for IDs `22345` and `2256`; the missing
   `Post_Code` column is reported, not fatal.
2. **Day 2**: Elena (`223457`) flies again from India. `SILVER.MEMBER_HISTORY` closes her USA version and opens an
   IND one; she leaves `TABLE_USA` and appears in `TABLE_INDIA` with `PREVIOUS_COUNTRY_CODE = 'USA'`. `RX10092`
   goes from `PENDING` to `COMPLETED`. Rejected with their rule: a blank name (DQ-1), country `NZ` (DQ-9), negative
   miles (DQ-21), a broken JSON line (DQ-20). A redemption for unknown member `999999` is shown as an orphan, and
   `VW_MEMBER_REDEMPTIONS` gives `COUNTRY_AT_TXN = 'USA'` for her redemptions before the move.
3. **Day 2 again**: both files are skipped as already loaded (checksum in `CTL.FILE_REGISTRY`); nothing changes.
4. **Excel samples** through the adapter: Mike flies in the USA (2021-12-30), later in Australia (2022-08-01), so he
   ends in `TABLE_AUSTRALIA` only, with no age (his DOB is the text `NULL`); Jonnathan is rejected for the
   enrollment date `2021-13-13` (DQ-3).

The run ends with `skypoints report`: runs, files, members per country table, rejects and warnings by rule,
country moves, and the flow balance of every table in the last run.

## Requirements map

| Expected output | Where it is | Tests |
|---|---|---|
| 1. DDL for the raw/landing, staging and country tables | Snowflake: `sql/snowflake/00_schemas.sql` to `05_gold.sql` (+ `06_seed_config.sql`). DuckDB: `sql/duckdb/00_schemas.sql` to `05_gold.sql` | every integration test builds the schema |
| 2. Staging table with Age and Stale_Member | `SILVER.STG_MEMBER`, loaded from `SILVER.V_MEMBER_CLEANSED` (`20_silver_views.sql`, `25_stage_members.sql`). Age = completed years at the feed date; Stale = more than 90 days since the last flight (or never flown) | `tests/integration/test_staging.py` |
| 3. Split into country tables, latest record wins | SCD2 MERGE into `SILVER.MEMBER_HISTORY` (`40_merge_silver.sql`), `SILVER.V_MEMBER_CURRENT`, then `50_publish_gold.sql`: upsert into the member's country table, delete from the old one | `tests/integration/test_scd2.py`, `test_gold.py` |
| 4. Flatten the JSON feed and join it back | `SILVER.V_REDEMPTION_FLAT` (`UNNEST` / `LATERAL FLATTEN`), `SILVER.REDEMPTION` (`60_redemptions.sql`), `GOLD.VW_MEMBER_REDEMPTIONS` (current country, country at transaction time, orphans) | `tests/integration/test_redemptions.py`, `tests/unit/test_json_feed.py` |
| 5. Data validations | Rule catalogue `config/dq_rules.yaml` + column spec `config/member_layout.yaml`, rendered into both dialects; rejects in `SILVER.REJECTS`; invariants in `55_invariants.sql`; sample issue → rule → test in [PRD §7.1](docs/PRD.md#71-issues-visible-in-the-sample-data--rule--test) | `tests/dq/`, `tests/unit/test_catalogue.py` |
| 6. Walkthrough | `skypoints demo`, `skypoints report`, `sql/snowflake/` as the production version | `tests/integration/test_demo.py` |

## Built vs designed

| Built and tested (DuckDB) | Designed only (docs) |
|---|---|
| Header-driven parsing of the member file, file-level checks (DQ-11..14), NDJSON / array / single-object JSON | Event-driven start: Event Grid, notification integration, triggered task (ADR-012) |
| Bronze → `STG_MEMBER` with Age and Stale; cleansing view with alias mapping and per-column formats | Load modes `INCREMENTAL` / `RANGE` / `FULL`, watermark and dry run (ADR-006) |
| Rule catalogue rendered to SQL; rejects with rule and class; DQ results; reject threshold (DQ-29) | Snapshots, rollback and retention jobs (ADR-009) |
| SCD2 history, current view, Gold country tables and views, ageing refresh, table statistics | Run summary email and alerts (ADR-011) |
| Redemption flatten, status rules, join view with country at transaction time | Reject lifecycle: replay, feedback file, expiry, archive (FR-23) |
| Invariants DQ-6, DQ-25, DQ-36, DQ-38, DQ-39 inside the publish transaction (rolled back on failure) | Auto-onboarding of new ISO countries (FR-16); countries come from `config/countries.yaml` |
| File registry (checksum, duplicates), run audit, CLI, Excel adapter | |
| Snowflake SQL rendered from the same config; not run against an account ([sql/snowflake/README.md](sql/snowflake/README.md)) | |

## Project layout

```
config/            countries.yaml, member_layout.yaml (spec column table), dq_rules.yaml, pipeline.yaml
sql/duckdb/        DDL, views and steps run by the pipeline and the tests ({{ }} placeholders filled from config/)
sql/snowflake/     production version, rendered from sql/snowflake/templates/ by `skypoints sql render`
src/skypoints/     cli.py, pipeline.py (one run), control.py, report.py, demo.py, snowflake.py, sqlgen.py, db.py
  ingest/          flat_file.py, json_feed.py, excel_adapter.py, bronze.py
  dq/              catalogue.py (YAML → SQL), gate.py, invariants.py
  transform/       stage.py, scd2.py, publish_gold.py, redemptions.py
tests/             unit/, dq/ (rule matrix), integration/ (DuckDB, end to end), fixtures/
data/sample/       day 1 and day 2 feeds, Excel samples
```

## Assumptions

The build follows the assumptions in [QUESTIONS.md §1](docs/QUESTIONS.md#1-assumptions). The most important ones: **Member ID is the key**, **latest = latest Last Flight Date**, **DOB is MMDDYYYY**, **Age/Stale are computed as of the feed date**, **unknown countries are quarantined**.

## Development approach

Requirements, assumptions and design decisions are written down first (BRD, PRD, QUESTIONS, DECISIONS), then the pipeline is built test-first in small commits, one milestone at a time. Development is AI-assisted (Claude as a pair programmer for analysis, documentation drafts and implementation); every change is reviewed and covered by tests before it is committed.
