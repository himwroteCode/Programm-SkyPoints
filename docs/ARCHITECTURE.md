# Proposed architecture — SkyPoints member data pipeline

> Proposal for review. Edit freely: the diagram exists in three editable forms (see below), all showing the same design as [PRD.md](PRD.md) §3.

![Proposed architecture](diagrams/architecture.svg)

## Editable versions

| File | Open / edit with | Best for |
|---|---|---|
| [diagrams/architecture.drawio](diagrams/architecture.drawio) | [app.diagrams.net](https://app.diagrams.net) (File > Open from device), or the draw.io VS Code extension | Drag boxes, recolour, export PNG/PDF for slides or wiki pages |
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
        blob[("Azure Blob Storage ADLS Gen2 - by feed_date - processed files are the RAW archive: hot, cool, archive tier")]
        eventQueue[["Azure Event Grid to Storage Queue - BlobCreated on members and redemptions only"]]
        notifInt[["Snowflake notification integration - TYPE QUEUE - no keys, consent and RBAC"]]
        stage[["Snowflake external stage via storage integration - directory table AUTO_REFRESH from events"]]
        loader[["SP_RUN_LOAD - INCREMENTAL, RANGE or FULL, dry run - COPY INTO only the run's feed_date folders"]]
        scheduler(["Start the run - stream on directory, triggered task, both _SUCCESS markers - CRON at cut-off as safety net"])
    end

    subgraph rawLayer ["3. RAW - transient, Time Travel 1 day"]
        rawMember[("RAW.MEMBER_PROFILE_RAW - all VARCHAR plus lineage")]
        rawRedemption[("RAW.REDEMPTION_RAW - VARIANT payload")]
    end

    subgraph stagingLayer ["4. STAGING - transient, typed and standardised"]
        standardise[["Standardise - trim, NULLs, dates, country aliases"]]
        derive[["Derive Age and Stale_Member - HELD if country disabled"]]
        flatten[["Flatten redemptions with LATERAL FLATTEN"]]
        dqGate{"DQ gate DQ-1 to DQ-30 - reject thresholds - PUBLISH or DRY_RUN"}
        stgMember[("STG.MEMBER_PROFILE - clustered COUNTRY_CODE, FEED_DATE")]
        stgRedemption[("STG.REDEMPTION")]
    end

    subgraph coreLayer ["5. CORE - Time Travel 7 days"]
        latestWins[["Latest record wins - MERGE by Member ID - onboard new ISO countries"]]
        master[("CORE.MEMBER_MASTER - one row per member - clustered COUNTRY_CODE, FEED_DATE")]
        redemptionMerge[["Dedup by txn_id - latest status wins"]]
        coreRedemption[("CORE.REDEMPTION")]
        snapshot[("SNAP zero-copy clones before FULL or RANGE - rollback by SWAP")]
    end

    subgraph countryLayer ["6. Country tables - Time Travel 4 days"]
        router[["Route enabled countries - remove from old country"]]
        tIndia[("TABLE_INDIA")]
        tUsa[("TABLE_USA")]
        tAus[("TABLE_AUSTRALIA")]
        tOther[("TABLE_xxx - auto-created for a new ISO country")]
    end

    subgraph consumeLayer ["7. Consumption"]
        joinView[("VW_MEMBER_REDEMPTIONS - redemptions joined to member master")]
    end

    subgraph controlLayer ["Control, quality and notifications - CTL schema"]
        runControl[("CTL.RUN_REQUEST and FEED_WATERMARK - mode, range, who")]
        fileRegistry[("CTL.FILE_REGISTRY - checksum, H header count, status")]
        refData[("REF.ISO_COUNTRY and REF.TIER")]
        rejects[("STG.REJECTS - reason code - CTL.DQ_THRESHOLD")]
        runAudit[("CTL.PIPELINE_RUN and STEP_LOG - rows per step")]
        notify(["Run summary email every run - immediate alerts: failed, files missing, overdue, cost"])
        countryControl[("CTL.COUNTRY_CONTROL - tables, aliases, on-off switch")]
    end

    memberFile -->|"Drops daily"| blob
    redemptionFeed -->|"Drops daily"| blob
    blob -->|"Read via"| stage
    blob -.->|"Blob events"| eventQueue
    eventQueue -.-> notifInt
    notifInt -.->|"Auto-refresh directory"| stage
    stage -.->|"New files stream"| scheduler
    stage --> loader
    scheduler -.->|"Triggers"| loader
    runControl -.->|"Mode and range"| scheduler
    loader -->|"Loads"| rawMember
    loader -->|"Loads"| rawRedemption
    loader -.->|"Register, skip duplicates"| fileRegistry

    rawMember --> standardise
    refData -.->|"ISO lookup"| standardise
    standardise --> derive
    derive --> dqGate
    rawRedemption --> flatten
    flatten --> dqGate
    dqGate -->|"Valid members"| stgMember
    dqGate -->|"Valid txns"| stgRedemption
    dqGate -.->|"Invalid"| rejects
    dqGate -.->|"Counts"| runAudit

    stgMember --> latestWins
    countryControl -.->|"Hold disabled, onboard new"| latestWins
    latestWins --> master
    stgRedemption --> redemptionMerge
    redemptionMerge --> coreRedemption
    master -.->|"Clone before reload"| snapshot

    master --> router
    countryControl -.->|"Enabled tables"| router
    router --> tIndia & tUsa & tAus & tOther

    master --> joinView
    coreRedemption -->|"Join on Member ID"| joinView

    runAudit -.->|"Finalizer builds summary"| notify
```

## How to read it (left to right)

| # | Layer | What happens | Why this way |
|---|---|---|---|
| 1 | Source | Source system drops the daily member file (`\|H\|`/`\|D\|` pipe-delimited) and the redemption JSON | Defined by the interface specification |
| 2 | Landing | The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)** under `/members/feed_date=YYYYMMDD/` and `/redemptions/feed_date=YYYYMMDD/`. Snowflake reads them through an **external stage** backed by a **storage integration** (no keys in SQL; Snowflake account in the same Azure region). Each new file raises an **Azure Event Grid** event into a **Storage Queue**; a Snowflake **notification integration** auto-refreshes the stage's directory table, and a **triggered task** on a stream over it starts the run once both feeds' `_SUCCESS` markers are in (a CRON run at the cut-off is the safety net, ADR-012). The **Snowflake Tasks** DAG then runs `SP_RUN_LOAD`'s request (or the daily `INCREMENTAL` one): a **batch `COPY INTO`** of only the run's `feed_date` folders, after registering each file in `CTL.FILE_REGISTRY` (DuckDB locally). Loaded files move to `processed/`, which is the long-term archive of RAW | Starting on events means tables are ready as soon as the source is done, with no polling cost. The feeds are daily, so a batch load is simpler, cheaper and easier to reconcile than continuous ingestion. COPY INTO loads many compressed files in parallel and skips files it already loaded. **Snowpipe auto-ingest is the fallback** if files turn out to arrive continuously (ADR-003) |
| 3 | RAW | Stored exactly as received: member columns as VARCHAR, JSON as VARIANT, plus file name, line number, run id. **Transient**, 1 day of Time Travel, rows purged after `RAW_KEEP_DAYS` | One bad value never fails a big load; every row is traceable and replayable |
| 4 | STAGING | Standardise (trim, `NULL` text, date formats, `AU`→`AUS`, `PHIL`→`PHL`), derive `Age` and `Stale_Member` as of the feed date, flatten redemptions, run DQ checks | Bad rows go to `STG.REJECTS` with a reason code instead of failing the load; reject % is checked against soft/hard limits. Rows of a **disabled country** are held, not lost |
| 5 | CORE | `MEMBER_MASTER` holds one row per Member ID; "latest record wins" MERGE decides each member's country. Redemptions are deduped by `txn_id` (latest status wins) | A single source of truth guarantees a member is never in two countries |
| 6 | Country tables | Router writes each changed member to its **enabled** country table and removes it from the old one. Tables are listed in `CTL.COUNTRY_CONTROL`; a new valid ISO country gets its table automatically | A new country needs no code; a country can be paused for a few days |
| 7 | Consumption | `VW_MEMBER_REDEMPTIONS` joins redemptions to the member master on `member_id`; unknown members are flagged as orphans | One join gives current country and tier for every redemption |
| — | Control, quality & notifications | `CTL` schema: `RUN_REQUEST` + `FEED_WATERMARK` (load modes), `PIPELINE_RUN` + `STEP_LOG` (run audit), `FILE_REGISTRY` (checksums, header counts), `COUNTRY_CONTROL`, `DQ_RESULTS` + `DQ_THRESHOLD`, `SNAPSHOT_REGISTRY`, `NOTIFICATION_CONFIG` + `ALERT_LOG`. One run summary email per run; immediate alerts only for failures, missing files, overdue runs and cost spikes | Idempotency, reconciliation (received = loaded + rejected + held), explainability, nobody has to watch the pipeline |

## Points you may want to change

- **Country tables as physical tables vs views** over `MEMBER_MASTER` (PRD FR-7, ADR-002). Views make "one country per member" automatic and save storage; tables match what the business asked for.
- **Landing is decided:** Azure Blob Storage + Snowflake external stage ([DECISIONS.md](DECISIONS.md) ADR-004). Loaded files move to `/processed/` (or `/archive/`) and lifecycle rules tier them to cool storage, then delete them after the retention period. Moving to AWS S3 or GCS would only change the stage definition.
- **Ingestion mode** is decided: daily batch `COPY INTO`, run by the Snowflake Tasks DAG, which file-arrival events start (ADR-012). If the Source System cannot write a `_SUCCESS` marker, completeness falls back to an expected file count plus a quiet period. Switch to **Snowpipe** only if the Source System starts sending files throughout the day and need to be loaded within minutes ([DECISIONS.md](DECISIONS.md) ADR-003). Everything after RAW stays the same.
- **Orchestration is decided:** Snowflake Tasks ([DECISIONS.md](DECISIONS.md) ADR-005), detailed below. Airflow or Azure Data Factory would only be needed if the pipeline had to coordinate systems outside Snowflake.
- **History of moves**: the diagram keeps only the current country (plus `PREVIOUS_COUNTRY_CODE`). If the business needs full history, add an SCD Type 2 table next to `MEMBER_MASTER`.
- **Unknown countries**: non-ISO codes go to `STG.REJECTS`; valid ISO codes are onboarded automatically (ADR-008). Set `AUTO_ENABLE_NEW_COUNTRY = FALSE` to create new countries disabled until approved.
- **Retention windows** (ADR-009): RAW/STG 1 day (transient), CORE 7, country tables 4. Shorter means cheaper; the country-table window needs permanent tables because transient ones are capped at 1 day.

## Orchestration: Snowflake Tasks DAG

One run at a time. Solid arrows are task dependencies (`AFTER`); dotted arrows go to the finalizer, which runs whatever happens. Full detail, with SQL sketches: [PRD.md §3.1–§3.8](PRD.md#31-snowflake-tasks-dag).

```mermaid
flowchart LR
    arrival(["T_FILE_ARRIVAL - triggered by the stage directory stream - both _SUCCESS markers in? queue INCREMENTAL request"])
    root(["T_ROOT_DAILY - started by T_FILE_ARRIVAL, or CRON at cut-off as safety net - SP_START_RUN: next CTL.RUN_REQUEST or INCREMENTAL, open CTL.PIPELINE_RUN, size warehouse, snapshot if FULL or RANGE"])
    loadMembers["T_LOAD_MEMBERS - register files, COPY INTO RAW per feed_date folder"]
    loadRedemptions["T_LOAD_REDEMPTIONS - register files, COPY INTO RAW per feed_date folder"]
    stageTask["T_STAGE - standardise, derive, flatten, HELD for disabled countries"]
    dqTask{"T_DQ_GATE - rejects, thresholds, reconciliation - PUBLISH or DRY_RUN"}
    coreMembers["T_MERGE_MEMBER_MASTER - WHEN PUBLISH - onboard new countries, latest record wins"]
    coreRedemptions["T_MERGE_REDEMPTIONS - WHEN PUBLISH - dedup by txn_id"]
    routeTask["T_ROUTE_COUNTRY - enabled country tables"]
    finalTask(["T_FINALIZE - always runs - close run, watermark, warehouse down, purge RAW, drop old snapshots, run summary email"])

    arrival -.->|"EXECUTE TASK"| root
    root --> loadMembers & loadRedemptions
    loadMembers & loadRedemptions --> stageTask
    stageTask --> dqTask
    dqTask --> coreMembers & coreRedemptions
    coreMembers --> routeTask
    routeTask -.-> finalTask
    coreRedemptions -.-> finalTask
```

## Operating the pipeline (cheat sheet)

| I want to... | Do this | Design |
|---|---|---|
| Know why today's run hasn't started | Check `CTL.FILE_REGISTRY` for the date: both feeds need a `MARKER` row (`_SUCCESS`). The cut-off run and the `FILES_MISSING` alert cover a missed event or a late source | ADR-012 |
| Let the daily run catch up after an outage | Nothing: `INCREMENTAL` loads every complete `feed_date` after `CTL.FEED_WATERMARK` | ADR-006 |
| Re-run or backfill dates | `CALL SP_RUN_LOAD('RANGE', '2024-01-10', '2024-01-15');` (add `force_reload => TRUE` for re-sent files) | ADR-006 |
| Rebuild everything after a logic change | `CALL SP_RUN_LOAD('FULL');` builds `*_BUILD` tables and swaps them in; a snapshot is taken first, warehouse scales up then down | ADR-006, ADR-009, ADR-010 |
| Test a file without publishing | `dry_run => TRUE`: load, stage, DQ and a preview in `CTL.STEP_LOG`, nothing published | ADR-006 |
| Undo a bad run | `CALL SP_ROLLBACK_RUN(:run_id);` (swaps the snapshot back) or clone `AT(OFFSET => ...)` within Time Travel | ADR-009 |
| Pause a country for a few days | `CALL SP_SET_COUNTRY_ENABLED('PHL', FALSE, until_date => '2024-01-20', reason => '...');` rows are held; re-enabling replays them | ADR-008 |
| See what a run did | `CTL.PIPELINE_RUN`, `CTL.STEP_LOG`, `CTL.FILE_REGISTRY`, `STG.REJECTS`, or the run summary email | ADR-007, ADR-011 |
| Resume a failed run where it stopped | `EXECUTE TASK T_ROOT_DAILY RETRY LAST;` | ADR-005 |

**Local equivalent:** the Python CLI (`skypoints run --mode ... [--dry-run]`) runs the same steps in the same order on DuckDB and writes the same `CTL` tables; `skypoints report` prints the run summary. It does not imitate the scheduler, warehouse sizing, Time Travel or clones.
