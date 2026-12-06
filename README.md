# SkyPoints Member Data Pipeline

A scalable ELT pipeline for the SkyPoints airline loyalty program. It ingests a daily pipe-delimited **member profile** file and a daily **JSON redemption** feed, validates them, derives **Age** and **Stale_Member**, routes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a table that joins back to members.

> Status: **core flow built and tested** on DuckDB (140 tests, 94% line coverage), with the Snowflake version rendered from the same config. What is built and what stays design-only is listed under [Built vs designed](#built-vs-designed).

## Check it in five minutes

```bash
git clone <this repository> && cd Programm-SkyPoints
uv sync                      # Python 3.10+ and uv (https://docs.astral.sh/uv/)
uv run pytest                # 140 tests, about 40 seconds
uv run skypoints demo        # four-step walkthrough on the sample feeds, ends with a report
```

On Windows these run as-is in PowerShell; `make test` (ruff + tests + coverage) and `make demo` are shortcuts where
`make` is installed. Then open the table that matters most:

```bash
uv run python -c "import duckdb; print(duckdb.connect('skypoints.duckdb', read_only=True).sql('SELECT * FROM GOLD.TABLE_INDIA'))"
```

## Requirements map

Every expected output, where it lives and the test that proves it. Snowflake files are under `sql/snowflake/`
(production version), DuckDB files under `sql/duckdb/` (run by the tests and the walkthrough); both are rendered
from the same `config/`.

| # | Expected output | What was built | Where | Proved by |
|---|---|---|---|---|
| 1a | DDL: raw / landing table | `BRONZE.MEMBER_PROFILE_RAW` and `BRONZE.REDEMPTION_RAW`: transient, one row per line exactly as received, with file name and line number; splitting and typing happen later, so one bad value never fails a load. Azure Blob external stage and file format. | `01_bronze.sql` | every integration test builds the schema; `tests/integration/test_staging.py::test_fr1_bronze_keeps_header_and_detail_rows_with_lineage` |
| 1b | DDL: staging table | `SILVER.STG_MEMBER`: typed columns from the column table of the specification, plus `AGE`, `STALE_MEMBER` and DQ flags; the sample's staging names (`Mem_Id`, `Enroll_Dt`, `County`, `FLAG`) are mapped in column comments | `02_silver.sql` | `test_staging.py` |
| 1c | DDL: country tables | `GOLD.TABLE_USA`, `GOLD.TABLE_INDIA`, ... created from one template for each country in `CTL.COUNTRY_CONTROL` (`config/countries.yaml`) | `05_gold.sql`, `50_publish_gold.sql` (`SP_ONBOARD_COUNTRY_TABLES`) | `tests/integration/test_gold.py::test_fr7_sample_lands_one_member_per_country_table` |
| 2 | Staging loaded with `Age` (from DOB) and `Stale_Member` (days since flight > 90) | `SILVER.V_MEMBER_CLEANSED` types and derives; `INSERT OVERWRITE` into `STG_MEMBER` each run. Age = completed years at the feed date; Stale = `Y` if more than 90 days since the last flight, or never flown | `20_silver_views.sql`, `25_stage_members.sql` | `test_staging.py::test_fr4_age_in_completed_years_as_of_feed_date`, `::test_fr5_stale_after_90_days`, `::test_fr5_never_flown_counts_as_stale` |
| 3a | Split members into per-country tables | Gold publish: upsert each changed member into its country's table; `AU` → `AUS`, `PHIL` → `PHL` through aliases | `50_publish_gold.sql` | `test_gold.py::test_fr7_sample_lands_one_member_per_country_table` |
| 3b | "Latest record wins" when a member moves | SCD2 MERGE into `SILVER.MEMBER_HISTORY`: the latest Last Flight Date wins (then feed date, then line); the old version is closed, the new one opened, and the member is deleted from the old country table in the same transaction | `40_merge_silver.sql`, `50_publish_gold.sql` | `tests/integration/test_scd2.py::test_fr6_member_moving_country_closes_old_version_and_opens_new_one`, `::test_fr6_latest_flight_wins_inside_one_file_whatever_the_order`, `test_gold.py::test_fr7_mover_leaves_the_old_table_and_records_where_it_came_from` |
| 4a | Flatten the JSON redemption feed into a queryable table | `SILVER.V_REDEMPTION_FLAT` (`LATERAL FLATTEN` in Snowflake, `UNNEST` in DuckDB) merged into `SILVER.REDEMPTION`, one row per `txn_id`; a later status update replaces the row | `20_silver_views.sql`, `21_redemption_view.sql`, `60_redemptions.sql` | `tests/integration/test_redemptions.py::test_fr8_sample_feed_flattens_into_two_transactions`, `::test_fr8_status_update_on_a_later_day_replaces_the_row` |
| 4b | Describe how it joins back to members | `GOLD.VW_MEMBER_REDEMPTIONS`: join on `MEMBER_ID` to the current member, plus the member's country **at the transaction date** from the SCD2 validity range; unknown members are kept and flagged as orphans | `70_gold_views.sql`, `72_gold_redemption_view.sql` | `test_redemptions.py::test_fr9_redemption_joins_current_member_and_country_at_transaction` |
| 5a | Mandatory field checks | DQ-1..3 (Name, ID, Enrollment Date), DQ-4 lengths for all 11 columns, generated from the column table in `config/member_layout.yaml` | `config/dq_rules.yaml`, `30_dq.sql` | `tests/dq/test_member_rules.py::test_dq_rule_matrix_fires_only_its_own_rule` (one bad row per rule) |
| 5b | Key-column uniqueness | DQ-6 one current version per member (checked before Gold is published), DQ-7 duplicate ID in a file, DQ-8 same ID with two names, DQ-31 the specification's key (Name + DOB under several IDs) | `config/dq_rules.yaml`, `55_invariants.sql` | `test_scd2.py::test_dq6_invariant_catches_two_current_versions`, `tests/dq/test_member_rules.py::test_dq7_duplicate_member_in_one_file_is_counted`, `::test_dq8_same_member_id_with_two_names_is_counted` |
| 5c | Checks for the issues visible in the sample | Non-ISO countries `PHIL` / `AU` (DQ-9), short IDs `22345` / `2256` (DQ-5), DOB format and lost leading zero (DQ-10, DQ-32), missing Post Code (DQ-13), date logic (DQ-15), bad JSON, negative miles, orphans (DQ-20..24). Full list: [PRD §7.1](docs/PRD.md#71-issues-visible-in-the-sample-data--rule--test), [QUESTIONS.md §3](docs/QUESTIONS.md#3-data-issues-found-in-the-samples-evidence) | `config/dq_rules.yaml`; rejects in `SILVER.REJECTS` with rule and class | `tests/dq/`, `test_redemptions.py::test_dq_redemption_rule_matrix` |
| 6 | Walkthrough | `skypoints demo` (four days of feeds, every case above) and `skypoints report` | `src/skypoints/demo.py`, `report.py` | `tests/integration/test_demo.py` |
| — | Billions of records a day | Set-based ELT in the warehouse, batch `COPY INTO` of split compressed files, only changed members rewritten (`RECORD_HASH`), clustering on `(COUNTRY_CODE, FEED_DATE)`, short Time Travel on rebuildable layers | [Scaling](#scaling-to-billions-of-rowsday-production), ADR-003, ADR-009, ADR-010, ADR-013 | design; Snowflake parts not yet run (see below) |
| — | Incremental history | Test-first commits: each `test(...)` commit is followed by the `feat(...)` commit that makes it pass, named after the requirement IDs in the PRD | `git log --oneline` | — |

## What the walkthrough shows

Output of `uv run skypoints demo`, shortened:

```
Country tables after day 1
GOLD_TABLE         MEMBER_ID  MEMBER_NAME  COUNTRY_CODE  DOB         AGE  LAST_FLIGHT_DATE  STALE_MEMBER
TABLE_USA          223457     Elena        USA           1985-03-05  38   2012-10-13        Y
TABLE_INDIA        223458     Ravi         IND           1985-03-05  38   2012-10-13        Y
TABLE_PHILIPPINES  223459     Mateo        PHL           1985-03-05  38   2012-10-13        Y
TABLE_CANADA       22345      Nora         CAN           1985-03-05  38   2012-10-13        Y
TABLE_AUSTRALIA    2256       Jacob        AUS           1985-03-05  38   2012-10-13        Y

Elena in SILVER.MEMBER_HISTORY (SCD2)
MEMBER_ID  COUNTRY_CODE  LAST_FLIGHT_DATE  VALID_FROM  VALID_TO    IS_CURRENT
223457     USA           2012-10-13        2024-01-15  2024-01-16  False
223457     IND           2024-01-10        2024-01-16              True

Redemptions joined back to members (GOLD.VW_MEMBER_REDEMPTIONS)
TXN_ID   MEMBER_ID  MEMBER_NAME  TXN_DATE    MILES_REDEEMED  STATUS     COUNTRY_CODE  COUNTRY_AT_TXN  IS_ORPHAN
RX10091  223457     Elena        2024-01-10  12000           COMPLETED  IND           USA             False
RX10092  223457     Elena        2024-01-13  5000            COMPLETED  IND           USA             False
RX10093  223457     Elena        2024-01-16  7000            PENDING    IND           IND             False
RX20001  999999                  2024-01-15  3000            COMPLETED                                True

Rejected rows (SILVER.REJECTS)
RUN_ID    FEED_TYPE   LINE  RECORD_KEY  REASON_CODE  REJECT_CLASS  REASON_DETAIL
RUN-0002  MEMBER      5     223461      DQ-9         AUTO_RETRY    Country maps to a configured country through its aliases
RUN-0002  MEMBER      6     223462      DQ-1         SOURCE_FIX    MEMBER_NAME is present
RUN-0002  REDEMPTION  3     RX20002     DQ-21        SOURCE_FIX    miles_redeemed is a positive integer and txn_date a valid YYYYMMDD date
RUN-0002  REDEMPTION  4                 DQ-20        SOURCE_FIX    JSON object parses and has member_id and txn_id

Mike in SILVER.MEMBER_HISTORY: latest flight (2022-08-01, AUS) wins
MEMBER_ID  MEMBER_NAME  COUNTRY_CODE  LAST_FLIGHT_DATE  VALID_FROM  VALID_TO    IS_CURRENT
942219     Mike         USA           2021-12-30        2024-02-01  2024-02-02  False
942219     Mike         AUS           2022-08-01        2024-02-02              True
```

The DQ-29 notes in the full output ("reject rate above the soft limit") are expected: the day 2 file is built to
contain bad rows.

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

## Built vs designed

| Built and tested (DuckDB) | Designed only (docs) |
|---|---|
| Header-driven parsing of the member file, file-level checks (DQ-11..14), NDJSON / array / single-object JSON | Event-driven start: Event Grid, notification integration, triggered task (ADR-012) |
| Bronze → `STG_MEMBER` with Age and Stale; cleansing view with alias mapping and per-column formats | Load modes `INCREMENTAL` / `RANGE` / `FULL`, watermark and dry run (ADR-006) |
| Rule catalogue rendered to SQL; rejects with rule and class; DQ results; reject threshold (DQ-29) | Snapshots, rollback and retention jobs (ADR-009) |
| SCD2 history, current view, Gold country tables and views, ageing refresh, table statistics | Run summary email and alerts (ADR-011) |
| Redemption flatten, status rules, join view with country at transaction time | Reject lifecycle: replay, feedback file, expiry, archive (FR-23) |
| Invariants DQ-6, DQ-25, DQ-36, DQ-38, DQ-39 inside the publish transaction (rolled back on failure) | Auto-onboarding of new ISO countries (FR-16); countries come from `config/countries.yaml` |
| | Volume benchmark with generated data (PRD NFR-9) |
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
