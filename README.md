# SkyPoints Member Data Pipeline

A scalable ELT pipeline for the SkyPoints airline loyalty program. It ingests a daily pipe-delimited **member profile** file and a daily **JSON redemption** feed, validates them, derives **Age** and **Stale_Member**, routes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a table that joins back to members.

> Status: **design complete, build pending.** This README describes the target solution. Sections marked *(after build)* are filled in as milestones land.

## Documents

| Doc | What it answers |
|---|---|
| [BRD.md](docs/BRD.md) | Why: business problem, objectives, rules, scope |
| [PRD.md](docs/PRD.md) | What and how: architecture, data model, requirements with acceptance criteria, DQ rules, milestones |
| [QUESTIONS.md](docs/QUESTIONS.md) | Assumptions, gray areas, data issues found, open questions for stakeholders |
| [DECISIONS.md](docs/DECISIONS.md) | Architecture decisions (ADR-001 Snowflake + DuckDB, ADR-002 country tables, ADR-003 batch COPY INTO, ADR-004 Azure Blob landing, ADR-005 Snowflake Tasks, ADR-006 to ADR-011 operability: load modes, control tables, country control, retention, sizing, notifications; ADR-012 event-driven start; ADR-013 medallion layers with SCD2 history; ADR-014 data quality framework, table statistics and reject lifecycle) |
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

## Quick start *(after build)*

```bash
# Requirements: Python 3.11+, uv (or pip)
uv sync                     # install deps
make test                   # ruff + pytest + coverage
make demo                   # runs the pipeline on the sample feeds into ./skypoints.duckdb

# Or step by step
uv run skypoints run --members data/sample/members_20240115_09000000.txt \
                     --redemptions data/sample/redemptions_20240115_09000000.json \
                     --feed-date 20240115
uv run skypoints report     # loaded/rejected counts, rejects by rule, members per country
```

## Walkthrough on sample data *(after build)*

1. `make reset demo` on the sample feeds → show `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES` (from `PHIL`), `TABLE_CANADA`, `TABLE_AUSTRALIA` (from `AU`), with `AGE` and `STALE_MEMBER`.
2. Show DQ warnings for IDs `22345` and `2256`, the reconciliation summary and `CTL.TABLE_STATS` (rows per table, flow balance). Run the rule-matrix fixture: every rule fires once on its own bad row.
3. Load a day-2 file where member `223457` moves USA → IND. Show it left `TABLE_USA` and appears in `TABLE_INDIA` with `PREVIOUS_COUNTRY_CODE = USA`.
4. Re-run day 2: nothing changes (idempotent, file marked `DUPLICATE` in the file registry).
5. Disable `PHL`, load a PHL row (held), re-enable and watch it publish; `skypoints report` shows the run summary with ⚠ and the disabled-country reminder.
6. Load the redemption feed twice (PENDING → COMPLETED). Query `VW_MEMBER_REDEMPTIONS`.
7. Load the Excel samples via the adapter: `Mike` ends up only in Australia; `Jonnathan` is rejected for an invalid enrollment date.
8. Run `scripts/generate_data.py --rows 10_000_000` and show the timed run.
9. Walk through `sql/snowflake/` as the production version.

## Project layout

See PRD §9. Short version: `sql/{snowflake,duckdb}/`, `src/skypoints/{ingest,transform,dq}/`, `tests/{unit,integration,fixtures}/`, `config/`, `scripts/`.

## Assumptions

The build follows the assumptions in [QUESTIONS.md §1](docs/QUESTIONS.md#1-assumptions). The most important ones: **Member ID is the key**, **latest = latest Last Flight Date**, **DOB is MMDDYYYY**, **Age/Stale are computed as of the feed date**, **unknown countries are quarantined**.

## Development approach

Requirements, assumptions and design decisions are written down first (BRD, PRD, QUESTIONS, DECISIONS), then the pipeline is built test-first in small commits, one milestone at a time. Development is AI-assisted (Claude as a pair programmer for analysis, documentation drafts and implementation); every change is reviewed and covered by tests before it is committed.
