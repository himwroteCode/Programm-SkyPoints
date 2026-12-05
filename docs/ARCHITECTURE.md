# Proposed architecture — SkyPoints member data pipeline

> Proposal for review. Edit freely: the diagram exists in three editable forms (see below), all showing the same design as [PRD.md](PRD.md) §3.

![Proposed architecture](diagrams/architecture.svg)

## Editable versions

| File | Open / edit with | Best for |
|---|---|---|
| [diagrams/architecture.drawio](diagrams/architecture.drawio) | [app.diagrams.net](https://app.diagrams.net) (File > Open from device), or the draw.io VS Code extension | Drag boxes, recolour, export PNG/PDF for the interview |
| [diagrams/architecture.mmd](diagrams/architecture.mmd) (same as the block below) | [mermaid.live](https://mermaid.live), GitHub, VS Code preview | Text edits that diff nicely in git |
| [diagrams/architecture.svg](diagrams/architecture.svg) | Any browser | Quick viewing |

## Mermaid source

```mermaid
flowchart LR
    subgraph sourceLayer ["1. Source System - daily"]
        memberFile[/"Member profile file - pipe delimited H and D records"/]
        redemptionFeed[/"Redemption feed - JSON or NDJSON"/]
    end

    subgraph landingLayer ["2. Landing - Azure and Snowflake"]
        blob[("Azure Blob Storage ADLS Gen2 - /members/ and /redemptions/ by feed_date")]
        stage[["Snowflake external stage via storage integration - no keys in SQL"]]
        loader[["Batch COPY INTO per feed_date - DuckDB locally"]]
        scheduler(["Snowflake Tasks DAG - root CRON task - one run per feed_date"])
    end

    subgraph rawLayer ["3. RAW - stored as received"]
        rawMember[("RAW.MEMBER_PROFILE_RAW - all VARCHAR plus lineage")]
        rawRedemption[("RAW.REDEMPTION_RAW - VARIANT payload")]
    end

    subgraph stagingLayer ["4. STAGING - typed and standardised"]
        standardise[["Standardise - trim, NULLs, dates, country aliases"]]
        derive[["Derive Age and Stale_Member as of feed_date"]]
        flatten[["Flatten redemptions with LATERAL FLATTEN"]]
        dqGate{"Data quality checks DQ-1 to DQ-26"}
        stgMember[("STG.MEMBER_PROFILE")]
        stgRedemption[("STG.REDEMPTION")]
    end

    subgraph coreLayer ["5. CORE"]
        latestWins[["Latest record wins - MERGE by Member ID"]]
        master[("CORE.MEMBER_MASTER - one row per member")]
        redemptionMerge[["Dedup by txn_id - latest status wins"]]
        coreRedemption[("CORE.REDEMPTION")]
    end

    subgraph countryLayer ["6. Country tables - generated from REF.COUNTRY"]
        router[["Route by COUNTRY_CODE and remove from old country"]]
        tIndia[("TABLE_INDIA")]
        tUsa[("TABLE_USA")]
        tAus[("TABLE_AUSTRALIA")]
        tOther[("TABLE_xxx - one per country")]
    end

    subgraph consumeLayer ["7. Consumption"]
        joinView[("VW_MEMBER_REDEMPTIONS - redemptions joined to member master")]
    end

    subgraph controlLayer ["Control and quality"]
        refData[("REF.COUNTRY and REF.TIER - aliases AU to AUS, PHIL to PHL")]
        rejects[("REJECTS tables - row, rule, reason")]
        audit[("AUDIT.LOAD_LOG and DQ_RESULTS - checksums and counts")]
    end

    memberFile -->|"Drops daily"| blob
    redemptionFeed -->|"Drops daily"| blob
    blob -->|"Read via"| stage
    stage --> loader
    scheduler -.->|"Triggers daily"| loader
    loader -->|"Loads"| rawMember
    loader -->|"Loads"| rawRedemption
    loader -.->|"Skips loaded files"| audit

    rawMember --> standardise
    refData -.->|"Lookup"| standardise
    standardise --> derive
    derive --> dqGate
    rawRedemption --> flatten
    flatten --> dqGate
    dqGate -->|"Valid members"| stgMember
    dqGate -->|"Valid txns"| stgRedemption
    dqGate -.->|"Invalid"| rejects
    dqGate -.->|"Counts"| audit

    stgMember --> latestWins
    latestWins --> master
    stgRedemption --> redemptionMerge
    redemptionMerge --> coreRedemption

    master --> router
    refData -.->|"Table list"| router
    router --> tIndia & tUsa & tAus & tOther

    master --> joinView
    coreRedemption -->|"Join on Member ID"| joinView
```

## How to read it (left to right)

| # | Layer | What happens | Why this way |
|---|---|---|---|
| 1 | Source | Source system drops the daily member file (`\|H\|`/`\|D\|` pipe-delimited) and the redemption JSON | Given by the assignment |
| 2 | Landing | The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)** under `/members/feed_date=YYYYMMDD/` and `/redemptions/feed_date=YYYYMMDD/`. Snowflake reads them through an **external stage** backed by a **storage integration** (no keys in SQL; Snowflake account in the same Azure region). A **Snowflake Tasks** DAG, started by a daily CRON root task, runs one **batch `COPY INTO`** per `feed_date`, which loads all of that day's files in parallel (DuckDB locally) | The feeds are daily, so a scheduled batch is simpler, cheaper and easier to reconcile than continuous ingestion. COPY INTO loads many compressed files in parallel and skips files it already loaded. **Snowpipe auto-ingest is the fallback** if files turn out to arrive continuously (ADR-003) |
| 3 | RAW | Stored exactly as received: member columns as VARCHAR, JSON as VARIANT, plus file name, line number, load id | One bad value never fails a big load; every row is traceable and replayable |
| 4 | STAGING | Standardise (trim, `NULL` text, date formats, `AU`→`AUS`, `PHIL`→`PHL`), derive `Age` and `Stale_Member` as of the feed date, flatten redemptions, run DQ checks | Bad rows go to REJECTS with a rule and reason instead of being dropped silently |
| 5 | CORE | `MEMBER_MASTER` holds one row per Member ID; "latest record wins" MERGE decides each member's country. Redemptions are deduped by `txn_id` (latest status wins) | A single source of truth guarantees a member is never in two countries |
| 6 | Country tables | Router writes each changed member to its country table and removes it from the old one. Tables are generated from `REF.COUNTRY` | Adding a country is a config row, not code |
| 7 | Consumption | `VW_MEMBER_REDEMPTIONS` joins redemptions to the member master on `member_id`; unknown members are flagged as orphans | One join gives current country and tier for every redemption |
| — | Control & quality | `AUDIT.LOAD_LOG` (file checksums → re-runs are skipped), `DQ_RESULTS` (counts per rule), `REJECTS`, `REF` tables | Idempotency, reconciliation (received = loaded + rejected), explainability |

## Points you may want to change

- **Country tables as physical tables vs views** over `MEMBER_MASTER` (PRD FR-7, ADR-002). Views make "one country per member" automatic and save storage; tables match the assignment wording.
- **Landing is decided:** Azure Blob Storage + Snowflake external stage ([DECISIONS.md](DECISIONS.md) ADR-004). Loaded files move to `/processed/` (or `/archive/`) and lifecycle rules tier them to cool storage, then delete them after the retention period. Moving to AWS S3 or GCS would only change the stage definition.
- **Ingestion mode** is decided: daily batch `COPY INTO`, triggered by the Snowflake Tasks DAG. Switch to **Snowpipe** only if the interviewer says files arrive throughout the day and need to be loaded within minutes ([DECISIONS.md](DECISIONS.md) ADR-003). Everything after RAW stays the same.
- **Orchestration is decided:** Snowflake Tasks ([DECISIONS.md](DECISIONS.md) ADR-005), detailed below. Airflow or Azure Data Factory would only be needed if the pipeline had to coordinate systems outside Snowflake.
- **History of moves**: the diagram keeps only the current country (plus `PREVIOUS_COUNTRY_CODE`). If the interviewer wants full history, add an SCD Type 2 table next to `MEMBER_MASTER`.
- **Unknown countries** go to REJECTS. A `TABLE_UNKNOWN` is the alternative.

## Orchestration: Snowflake Tasks DAG

One run per `feed_date`. Solid arrows are task dependencies (`AFTER`); dotted arrows go to the finalizer, which runs whatever happens.

```mermaid
flowchart LR
    root(["T_ROOT_DAILY - CRON 02:00 UTC - resolve feed_date, check files complete, open run"])
    loadMembers["T_LOAD_MEMBERS - COPY INTO RAW.MEMBER_PROFILE_RAW"]
    loadRedemptions["T_LOAD_REDEMPTIONS - COPY INTO RAW.REDEMPTION_RAW"]
    stageTask["T_STAGE - standardise, derive Age and Stale, flatten JSON"]
    dqTask{"T_DQ_GATE - rejects, DQ_RESULTS, reconciliation - fails the run if broken"}
    coreMembers["T_MERGE_MEMBER_MASTER - latest record wins"]
    coreRedemptions["T_MERGE_REDEMPTIONS - dedup by txn_id"]
    routeTask["T_ROUTE_COUNTRY - country tables"]
    finalTask(["T_FINALIZE - always runs - close run, move files to processed, alert on failure"])

    root --> loadMembers & loadRedemptions
    loadMembers & loadRedemptions --> stageTask
    stageTask --> dqTask
    dqTask --> coreMembers & coreRedemptions
    coreMembers --> routeTask
    routeTask -.-> finalTask
    coreRedemptions -.-> finalTask
```

**How a run works**

1. `T_ROOT_DAILY` runs on a CRON schedule (`USING CRON 0 2 * * * UTC`, time to be agreed with the Source System). It calls `SP_START_RUN()`, which:
   - picks the `feed_date`: an override row in `AUDIT.RUN_CONTROL` if one exists (re-runs and backfills), otherwise yesterday's date;
   - checks the day's files are complete in `@RAW.LANDING` (control/`_SUCCESS` file or expected count; see Q-14);
   - writes a new `LOAD_ID` with status `STARTED` to `AUDIT.RUN_CONTROL` and passes `feed_date` + `LOAD_ID` to the children with `SYSTEM$SET_RETURN_VALUE`. Child procedures read the open run from `AUDIT.RUN_CONTROL`.
   - If files are not complete, it ends without starting children and the next schedule (or a retry) picks the date up.
2. The two COPY tasks run **in parallel**, each reading only `.../feed_date=YYYYMMDD/`.
3. Every child task calls one stored procedure (`CALL SP_STAGE(:load_id)`, ...), so the SQL lives in versioned files, not inside task definitions.
4. `T_DQ_GATE` raises an error when a blocking rule fails (DQ-6, DQ-25 or a FAIL_FILE rule). Snowflake then **does not run any downstream task**, so nothing bad is published to CORE or the country tables.
5. `T_FINALIZE` is a **finalizer task** (`FINALIZE = T_ROOT_DAILY`): it always runs, success or failure. It closes the run in `AUDIT.RUN_CONTROL`, moves loaded files to `processed/` on success, and the root's `ERROR_INTEGRATION` (Azure Event Grid notification integration) sends failure alerts.
6. Root task settings: `TASK_AUTO_RETRY_ATTEMPTS = 2`, `SUSPEND_TASK_AFTER_NUM_FAILURES = 3`, `ALLOW_OVERLAPPING_EXECUTION = FALSE` (one run at a time). Tasks run on a dedicated warehouse `WH_PIPELINE` sized for the batch (auto-suspend after the run); serverless tasks are an option.

**Re-running a `feed_date`**

- **Resume a failed run** from the failed task: `EXECUTE TASK T_ROOT_DAILY RETRY LAST;`
- **Re-run or backfill a specific date**: `CALL SP_RERUN('20240115');` inserts an override row in `AUDIT.RUN_CONTROL` and calls `EXECUTE TASK T_ROOT_DAILY`.
- Re-runs are **idempotent**: COPY INTO skips files it already loaded (load history), STG for that `feed_date` is delete-then-insert, and CORE/country steps use MERGE, so running a date twice gives the same result.
- If the source **re-sends corrected files** for a date: `SP_RERUN('20240115', reload => TRUE)` deletes that date's RAW/STG rows and COPYs with `FORCE = TRUE`. Latest-wins in CORE then applies the corrected records.

**Local equivalent:** the Python CLI (`skypoints run --feed-date ...`) runs the same steps in the same order on DuckDB. It does not imitate the scheduler.
