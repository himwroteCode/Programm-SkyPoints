# SkyPoints Member Data Pipeline

A scalable ELT pipeline for the SkyPoints airline loyalty program (Incubyte Data Engineer assessment). It ingests a daily pipe-delimited **member profile** file and a daily **JSON redemption** feed, validates them, derives **Age** and **Stale_Member**, routes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a table that joins back to members.

> Status: **design complete, build pending.** This README describes the target solution. Sections marked *(after build)* are filled in as milestones land.

## Documents

| Doc | What it answers |
|---|---|
| [BRD.md](docs/BRD.md) | Why: business problem, objectives, rules, scope |
| [PRD.md](docs/PRD.md) | What and how: architecture, data model, requirements with acceptance criteria, DQ rules, milestones |
| [QUESTIONS.md](docs/QUESTIONS.md) | Assumptions, gray areas, data issues found, questions for the interviewer |
| [DECISIONS.md](docs/DECISIONS.md) | Architecture decisions (ADR-001 Snowflake + DuckDB, ADR-002 country tables, ADR-003 batch COPY INTO, ADR-004 Azure Blob landing, ADR-005 Snowflake Tasks) |
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | Proposed architecture diagram (SVG, editable draw.io and Mermaid) |
| [docs/diagrams/](docs/diagrams/) | Architecture diagram sources (draw.io, Mermaid, SVG) |

## Architecture at a glance

![Proposed architecture](docs/diagrams/architecture.svg)


```
 members_YYYYMMDD_*.txt ─┐                                         ┌─► COUNTRY.TABLE_INDIA
                         ├─► RAW ─► STAGING ─► DQ gate ─► CORE ────┼─► COUNTRY.TABLE_USA
 redemptions_*.json ─────┘   (as-is) (typed,   │         MEMBER_   └─► ... (one per REF.COUNTRY row)
                                      Age,     ▼         MASTER
                                      Stale)  REJECTS    (latest    CORE.REDEMPTION ─► VW_MEMBER_REDEMPTIONS
                                              + AUDIT     wins)      (flattened, deduped)
```

Key design choices (details in PRD §2–§3):
- **ELT in the warehouse**: set-based SQL scales to billions of rows; Python only orchestrates and validates config.
- **Azure Blob landing + Snowflake external stage**: files never pass through a server of ours; S3/GCS would only change the stage definition.
- **Snowflake for production, DuckDB locally**: same logic, two dialects. Tests and the live demo run on a laptop with no cloud account.
- **RAW stores everything as strings**: one bad value never fails a billion-row load; bad rows are rejected later with a reason.
- **Member master + country tables**: one row per member in `CORE.MEMBER_MASTER`, then routed. A member can never be in two country tables.
- **Incremental and idempotent**: file checksums in `AUDIT.LOAD_LOG`, MERGE everywhere, `as_of` = feed business date.
- **Config-driven countries**: add a country (and its aliases like `AU`, `PHIL`) in `config/countries.yaml`; its table is created on the next run.

## Scaling to billions of rows/day (production)

1. Source drops compressed, split files (100–250 MB each) into **Azure Blob Storage (ADLS Gen2)** under `/members/feed_date=YYYYMMDD/` and `/redemptions/feed_date=YYYYMMDD/`. Snowflake reads them through an **external stage** with a **storage integration** (no keys in SQL) ([DECISIONS.md](docs/DECISIONS.md) ADR-004).
2. A **Snowflake Tasks** DAG (daily CRON root task) runs one **batch `COPY INTO`** per `feed_date`, which loads all of the day's files in parallel into RAW; already-loaded files are skipped. **Snowpipe** auto-ingest is the fallback if files ever arrive continuously ([DECISIONS.md](docs/DECISIONS.md) ADR-003).
3. Staging, DQ and MERGE run as set-based SQL on a right-sized warehouse (scale up for the daily batch, suspend after).
4. Tables are **clustered** by `FEED_DATE` (RAW/STG) and `COUNTRY_CODE` (master) so each step prunes to the day's data.
5. MERGE only touches members whose `RECORD_HASH` changed, so cost follows daily change volume, not history.
6. JSON lands as `VARIANT` and is flattened with `LATERAL FLATTEN`; no pre-parsing service needed.
7. Orchestrated by a **Snowflake Tasks DAG**, one run per `feed_date`: COPY tasks in parallel → stage → DQ gate → CORE → country tables, plus a finalizer task that always closes the run and alerts on failure. A failed DQ gate stops every downstream task. Re-run a date with `CALL SP_RERUN('YYYYMMDD')`; resume a failed run with `EXECUTE TASK T_ROOT_DAILY RETRY LAST` ([ARCHITECTURE.md](docs/ARCHITECTURE.md#orchestration-snowflake-tasks-dag)).

## Quick start *(after build)*

```bash
# Requirements: Python 3.11+, uv (or pip)
uv sync                     # install deps
make test                   # ruff + pytest + coverage
make demo                   # runs the pipeline on the assignment samples into ./skypoints.duckdb

# Or step by step
uv run skypoints run --members data/sample/members_20240115_09000000.txt \
                     --redemptions data/sample/redemptions_20240115_09000000.json \
                     --feed-date 20240115
uv run skypoints report     # loaded/rejected counts, rejects by rule, members per country
```

## Live demo script *(after build)*

1. `make reset demo` on the assignment sample → show `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES` (from `PHIL`), `TABLE_CANADA`, `TABLE_AUSTRALIA` (from `AU`), with `AGE` and `STALE_MEMBER`.
2. Show DQ warnings for IDs `22345` and `2256`, and the reconciliation summary.
3. Load a day-2 file where member `223457` moves USA → IND. Show it left `TABLE_USA` and appears in `TABLE_INDIA` with `PREVIOUS_COUNTRY_CODE = USA`.
4. Re-run day 2: nothing changes (idempotent, file `SKIPPED`).
5. Load the redemption feed twice (PENDING → COMPLETED). Query `VW_MEMBER_REDEMPTIONS`.
6. Load the Excel samples via the adapter: `Mike` ends up only in Australia; `Jonnathan` is rejected for an invalid enrollment date.
7. Run `scripts/generate_data.py --rows 10_000_000` and show the timed run.
8. Walk through `sql/snowflake/` as the production version.

## Project layout

See PRD §9. Short version: `sql/{snowflake,duckdb}/`, `src/skypoints/{ingest,transform,dq}/`, `tests/{unit,integration,fixtures}/`, `config/`, `scripts/`.

## Assumptions

The build follows the assumptions in [QUESTIONS.md §1](docs/QUESTIONS.md#1-assumptions). The most important ones: **Member ID is the key**, **latest = latest Last Flight Date**, **DOB is MMDDYYYY**, **Age/Stale are computed as of the feed date**, **unknown countries are quarantined**.

## How AI was used

Claude was used to analyse the assignment, list ambiguities, draft these docs, and pair on TDD implementation. Every generated piece is reviewed, covered by tests written first, and committed in small steps so the evolution is visible in git history.
