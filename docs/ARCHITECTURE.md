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
        blob[("Azure Blob Storage ADLS Gen2 - by feed_date - processed files are the Bronze archive: hot, cool, archive tier")]
        eventQueue[["Azure Event Grid to Storage Queue - BlobCreated on members and redemptions only"]]
        notifInt[["Snowflake notification integration - TYPE QUEUE - no keys, consent and RBAC"]]
        stage[["Snowflake external stage via storage integration - directory table AUTO_REFRESH from events"]]
        loader[["SP_RUN_LOAD - INCREMENTAL, RANGE or FULL, dry run - COPY INTO only the run's feed_date folders"]]
        scheduler(["Start the run - stream on directory, triggered task, both _SUCCESS markers - CRON at cut-off as safety net"])
    end

    subgraph bronzeLayer ["3. Bronze - transient, Time Travel 1 day"]
        rawMember[("BRONZE.MEMBER_PROFILE_RAW - all VARCHAR plus lineage")]
        rawRedemption[("BRONZE.REDEMPTION_RAW - VARIANT payload")]
    end

    subgraph silverLayer ["4. Silver - permanent, Time Travel 7 days"]
        cleanseView[["SILVER.V_MEMBER_CLEANSED view - trim, dates, country aliases, Age, Stale_Member, DQ flags, HELD if country disabled"]]
        flattenView[["SILVER.V_REDEMPTION_FLAT view - LATERAL FLATTEN"]]
        dqGate{"DQ gate DQ-1 to DQ-30 - reject thresholds - PUBLISH or DRY_RUN"}
        scd2Merge[["One SCD2 MERGE - dedup, latest record wins, close old version, insert new - onboard new ISO countries"]]
        history[("SILVER.MEMBER_HISTORY - SCD2 VALID_FROM, VALID_TO, IS_CURRENT - clustered COUNTRY_CODE, FEED_DATE")]
        currentView[["SILVER.V_MEMBER_CURRENT view - IS_CURRENT, one row per member"]]
        silverRedemption[("SILVER.REDEMPTION - dedup by txn_id, latest status wins")]
        snapshot[("SNAP zero-copy clones before FULL or RANGE - rollback by SWAP")]
    end

    subgraph goldLayer ["5. Gold - permanent, Time Travel 11 days"]
        publish[["Publish changed members to enabled country tables - remove movers from old country"]]
        tIndia[("GOLD.TABLE_INDIA")]
        tUsa[("GOLD.TABLE_USA")]
        tOther[("GOLD.TABLE_xxx - auto-created for a new ISO country")]
        countryViews[["GOLD.V_INDIA, V_USA ... views - zero-storage alternative"]]
        historyView[["GOLD.V_MEMBER_HISTORY view - full timeline, country moves"]]
        joinView[["GOLD.VW_MEMBER_REDEMPTIONS view - current country and COUNTRY_AT_TXN"]]
    end

    subgraph controlLayer ["Control, quality and notifications - CTL schema"]
        runControl[("CTL.RUN_REQUEST and FEED_WATERMARK - mode, range, who")]
        fileRegistry[("CTL.FILE_REGISTRY - checksum, H header count, status")]
        refData[("REF.ISO_COUNTRY and REF.TIER")]
        rejects[("SILVER.REJECTS - reason code - CTL.DQ_THRESHOLD")]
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

    rawMember --> cleanseView
    refData -.->|"ISO lookup"| cleanseView
    countryControl -.->|"Aliases, hold disabled"| cleanseView
    rawRedemption --> flattenView
    cleanseView --> dqGate
    flattenView --> dqGate
    dqGate -.->|"Invalid"| rejects
    dqGate -.->|"Counts"| runAudit
    dqGate -->|"PUBLISH"| scd2Merge
    scd2Merge --> history
    dqGate -->|"Valid txns"| silverRedemption
    history --> currentView
    history -.->|"Clone before reload"| snapshot

    currentView --> publish
    countryControl -.->|"Enabled tables"| publish
    publish --> tIndia & tUsa & tOther
    currentView --> countryViews
    history --> historyView
    silverRedemption --> joinView
    currentView --> joinView

    runAudit -.->|"Finalizer builds summary"| notify
```

## How to read it (left to right)

| # | Layer | What happens | Why this way |
|---|---|---|---|
| 1 | Source | Source system drops the daily member file (`\|H\|`/`\|D\|` pipe-delimited) and the redemption JSON | Defined by the interface specification |
| 2 | Landing | The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)** under `/members/feed_date=YYYYMMDD/` and `/redemptions/feed_date=YYYYMMDD/`. Snowflake reads them through an **external stage** backed by a **storage integration** (no keys in SQL; Snowflake account in the same Azure region). Each new file raises an **Azure Event Grid** event into a **Storage Queue**; a Snowflake **notification integration** auto-refreshes the stage's directory table, and a **triggered task** on a stream over it starts the run once both feeds' `_SUCCESS` markers are in (a CRON run at the cut-off is the safety net, ADR-012). The **Snowflake Tasks** DAG then runs `SP_RUN_LOAD`'s request (or the daily `INCREMENTAL` one): a **batch `COPY INTO`** of only the run's `feed_date` folders, after registering each file in `CTL.FILE_REGISTRY` (DuckDB locally). Loaded files move to `processed/`, which is the long-term archive of Bronze | Starting on events means tables are ready as soon as the source is done, with no polling cost. The feeds are daily, so a batch load is simpler, cheaper and easier to reconcile than continuous ingestion. COPY INTO loads many compressed files in parallel and skips files it already loaded. **Snowpipe auto-ingest is the fallback** if files turn out to arrive continuously (ADR-003) |
| 3 | Bronze | Stored exactly as received: member columns as VARCHAR, JSON as VARIANT, plus file name, line number, run id. **Transient**, 1 day of Time Travel, rows purged after `RAW_KEEP_DAYS` | One bad value never fails a big load; every row is traceable and replayable from the files |
| 4 | Silver | **Views** over Bronze standardise (trim, `NULL` text, date formats, `AU`→`AUS`, `PHIL`→`PHL`), derive `Age` and `Stale_Member` as of the feed date, flatten redemptions and flag DQ issues; nothing is stored until the DQ gate passes. Then **one SCD2 MERGE** writes `SILVER.MEMBER_HISTORY`: latest record wins, the old version of each changed member is closed and the new one inserted. `V_MEMBER_CURRENT` shows one row per member. Redemptions are deduped by `txn_id`. **Permanent**, 7 days of Time Travel | No staging copy and no separate master: each member version is stored once. Bad rows go to `SILVER.REJECTS` with a reason code; reject % is checked against soft/hard limits. Rows of a **disabled country** are held, not lost. The history of every change, including country moves, is kept for good |
| 5 | Gold | Country **tables** for consumers, loaded from `V_MEMBER_CURRENT` for the members changed by the run; a mover is removed from the old table in the same transaction. Tables are listed in `CTL.COUNTRY_CONTROL`; a new valid ISO country gets its table automatically. **Views** are ready next to them: per-country views (zero storage), `V_MEMBER_HISTORY` (full timeline) and `VW_MEMBER_REDEMPTIONS` (current country and country at transaction time). **Permanent**, 11 days of Time Travel | The tables are what the business asked for and are cheap to read; they can be rebuilt from Silver at any time. A new country needs no code; a country can be paused for a few days |
| — | Control, quality & notifications | `CTL` schema: `RUN_REQUEST` + `FEED_WATERMARK` (load modes), `PIPELINE_RUN` + `STEP_LOG` (run audit), `FILE_REGISTRY` (checksums, header counts), `COUNTRY_CONTROL`, `DQ_RESULTS` + `DQ_THRESHOLD`, `SNAPSHOT_REGISTRY`, `NOTIFICATION_CONFIG` + `ALERT_LOG`. One run summary email per run; immediate alerts only for failures, missing files, overdue runs and cost spikes | Idempotency, reconciliation (received = loaded + rejected + held), explainability, nobody has to watch the pipeline |

## Points you may want to change

- **Medallion layers** (ADR-013): Bronze, Silver (SCD2 history) and Gold. There is no persisted staging layer and no separate member master.
- **Gold country tables vs views** over `SILVER.V_MEMBER_CURRENT` (PRD FR-7, ADR-002). Both are built; views make "one country per member" automatic and store nothing, tables match what the business asked for and are what consumers read today.
- **Landing is decided:** Azure Blob Storage + Snowflake external stage ([DECISIONS.md](DECISIONS.md) ADR-004). Loaded files move to `/processed/` (or `/archive/`) and lifecycle rules tier them to cool storage, then delete them after the retention period. Moving to AWS S3 or GCS would only change the stage definition.
- **Ingestion mode** is decided: daily batch `COPY INTO`, run by the Snowflake Tasks DAG, which file-arrival events start (ADR-012). If the Source System cannot write a `_SUCCESS` marker, completeness falls back to an expected file count plus a quiet period. Switch to **Snowpipe** only if the Source System starts sending files throughout the day and need to be loaded within minutes ([DECISIONS.md](DECISIONS.md) ADR-003). Everything after Bronze stays the same.
- **Orchestration is decided:** Snowflake Tasks ([DECISIONS.md](DECISIONS.md) ADR-005), detailed below. Airflow or Azure Data Factory would only be needed if the pipeline had to coordinate systems outside Snowflake.
- **History of changes** is kept in `SILVER.MEMBER_HISTORY` (SCD2) and exposed by `GOLD.V_MEMBER_HISTORY`. If Time Travel churn from closing versions ever dominates the cost, switch to insert-only history (ADR-013).
- **Unknown countries**: non-ISO codes go to `SILVER.REJECTS`; valid ISO codes are onboarded automatically (ADR-008). Set `AUTO_ENABLE_NEW_COUNTRY = FALSE` to create new countries disabled until approved.
- **Retention windows** (ADR-009): Bronze 1 day (transient), Silver 7, Gold 11 (permanent). Shorter means cheaper; more than 1 day needs permanent tables (transient ones are capped at 1 day) and Enterprise edition.

## Orchestration: Snowflake Tasks DAG

One run at a time. Solid arrows are task dependencies (`AFTER`); dotted arrows go to the finalizer, which runs whatever happens. Full detail, with SQL sketches: [PRD.md §3.1–§3.9](PRD.md#31-snowflake-tasks-dag).

```mermaid
flowchart LR
    arrival(["T_FILE_ARRIVAL - triggered by new files in the stage directory stream - day complete? queue INCREMENTAL request, EXECUTE TASK root"])
    root(["T_ROOT_DAILY - started by T_FILE_ARRIVAL, or CRON at cut-off as safety net - SP_START_RUN: take next CTL.RUN_REQUEST or INCREMENTAL, open CTL.PIPELINE_RUN, size warehouse, snapshot if FULL or RANGE"])
    loadMembers["T_LOAD_MEMBERS - register files in CTL.FILE_REGISTRY, COPY INTO BRONZE per feed_date folder"]
    loadRedemptions["T_LOAD_REDEMPTIONS - register files, COPY INTO BRONZE per feed_date folder"]
    dqTask{"T_DQ_GATE - reads the Silver cleansing views - SILVER.REJECTS, DQ_RESULTS, thresholds, reconciliation - returns PUBLISH or DRY_RUN, fails the run if broken"}
    silverMembers["T_MERGE_SILVER_MEMBERS - WHEN gate = PUBLISH - onboard new countries, one SCD2 MERGE, latest record wins"]
    silverRedemptions["T_MERGE_SILVER_REDEMPTIONS - WHEN gate = PUBLISH - dedup by txn_id"]
    goldTask{"T_PUBLISH_GOLD - assert one current row per member, then route changed members to enabled country tables"}
    finalTask(["T_FINALIZE - always runs - close run, advance watermark, size warehouse down, move files, purge Bronze, drop old snapshots, send run summary email"])

    arrival -.->|"EXECUTE TASK"| root
    root --> loadMembers & loadRedemptions
    loadMembers & loadRedemptions --> dqTask
    dqTask --> silverMembers & silverRedemptions
    silverMembers --> goldTask
    goldTask -.-> finalTask
    silverRedemptions -.-> finalTask
```

## Operating the pipeline (cheat sheet)

| I want to... | Do this | Design |
|---|---|---|
| Know why today's run hasn't started | Check `CTL.FILE_REGISTRY` for the date: both feeds need a `MARKER` row (`_SUCCESS`). The cut-off run and the `FILES_MISSING` alert cover a missed event or a late source | ADR-012 |
| Let the daily run catch up after an outage | Nothing: `INCREMENTAL` loads every complete `feed_date` after `CTL.FEED_WATERMARK` | ADR-006 |
| Re-run or backfill dates | `CALL SP_RUN_LOAD('RANGE', '2024-01-10', '2024-01-15');` (add `force_reload => TRUE` for re-sent files) | ADR-006 |
| Rebuild everything after a logic change | `CALL SP_RUN_LOAD('FULL');` builds `*_BUILD` tables and swaps them in; a snapshot is taken first, warehouse scales up then down | ADR-006, ADR-009, ADR-010 |
| Test a file without publishing | `dry_run => TRUE`: load Bronze, run DQ through the Silver views and write a preview in `CTL.STEP_LOG`; nothing written to Silver or Gold | ADR-006 |
| Undo a bad run | `CALL SP_ROLLBACK_RUN(:run_id);` (swaps the snapshot back) or clone `AT(OFFSET => ...)` within Time Travel | ADR-009 |
| Pause a country for a few days | `CALL SP_SET_COUNTRY_ENABLED('PHL', FALSE, until_date => '2024-01-20', reason => '...');` rows are held; re-enabling replays them | ADR-008 |
| See what a run did | `CTL.PIPELINE_RUN`, `CTL.STEP_LOG`, `CTL.FILE_REGISTRY`, `SILVER.REJECTS`, or the run summary email | ADR-007, ADR-011 |
| See a member's past countries | `SELECT * FROM GOLD.V_MEMBER_HISTORY WHERE MEMBER_ID = '223457' ORDER BY VALID_FROM;` | ADR-013 |
| Rebuild a Gold table | `CALL SP_REBUILD_GOLD('IND');` reloads it from `SILVER.V_MEMBER_CURRENT` | ADR-013 |
| Resume a failed run where it stopped | `EXECUTE TASK T_ROOT_DAILY RETRY LAST;` | ADR-005 |

**Local equivalent:** the Python CLI (`skypoints run --mode ... [--dry-run]`) runs the same steps in the same order on DuckDB and writes the same `CTL` tables; `skypoints report` prints the run summary. It does not imitate the scheduler, warehouse sizing, Time Travel or clones.
