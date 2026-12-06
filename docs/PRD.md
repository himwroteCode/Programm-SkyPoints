# PRD — SkyPoints Member Data Pipeline

> Product/Technical Requirements Document. Written so that any engineer can build the solution from it, step by step, test-first.
> Business context: [BRD.md](BRD.md). Ambiguities and decisions: [QUESTIONS.md](QUESTIONS.md). Source: the SkyPoints feed interface specification.

---

## 0. How to use this document

1. Read §1–§6 for what to build. Build in the order of §11 (milestones), **one milestone = one or more small commits**.
2. Work **TDD**: write the failing test from the acceptance criteria (AC) first, then the code, then refactor.
3. Every requirement has an ID (`FR-x`, `DQ-x`, `NFR-x`). Reference IDs in test names and commit messages, e.g. `test_fr6_member_moved_country_latest_wins`.
4. When this PRD is silent or ambiguous, follow the **Assumptions** in §12 / QUESTIONS.md and do not invent new rules. If you must, add the decision to `docs/DECISIONS.md`.
5. Do not hardcode country lists, column positions or dates in logic. Put them in config / reference tables.

---

## 1. Goal

Build an **ELT pipeline** that ingests two daily feeds (pipe-delimited member profiles and a JSON redemption feed), validates and standardises them, derives `Age` and `Stale_Member`, keeps every member version (history), publishes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a joinable table. It must be designed for **billions of rows/day** and runnable **locally on a laptop** for development, tests and walkthroughs.

## 2. Solution approach (recommended)

**Two execution targets, one set of logic:**

| Target | Purpose | Engine |
|---|---|---|
| Local / dev / tests | Local runs and walkthroughs without a cloud account, fast pytest suite | **DuckDB** (embedded, columnar, out-of-core, reads CSV/JSON/Parquet natively) |
| Production (reference) | Billions of rows per day | **Snowflake** (Azure Blob external stage + daily batch COPY INTO, VARIANT + LATERAL FLATTEN, MERGE, clustering) |

- SQL is the primary transformation language (set-based, scales on the warehouse). Python orchestrates, parses config, runs validations and the CLI.
- Snowflake DDL/DML lives in `sql/snowflake/`. DuckDB equivalents in `sql/duckdb/` are what tests execute. Keep the two dialects as close as possible and note differences in comments.
- **Medallion layers (ADR-013):** `BRONZE` (as received, transient, Time Travel 1 day) → `SILVER` (cleansed, typed and derived into a **transient staging table** refilled every run, validated, then merged into **one SCD2 member history table** with a current-row view, plus redemptions and rejects; permanent, Time Travel 7 days) → `GOLD` (per-country tables for consumers, plus zero-storage country views and a history view; permanent, Time Travel 11 days). Silver starts with **`SILVER.STG_MEMBER`, the staging table**: transient and run-scoped, emptied and refilled on every run from the cleansing view, it holds the run's typed member rows with **`Age` and `Stale_Member` derived** and the DQ flags set. The DQ gate and the SCD2 MERGE both read it, so the cleansing logic runs once and both steps see exactly the same rows. It keeps no history and has no Time Travel; the permanent truth is `SILVER.MEMBER_HISTORY`. There is **no separate member master**: each member version is stored once in Silver and each current row once more in Gold. The `CTL` schema holds run control, audit, the file registry and country control (§5.3).
- **Data quality is a framework, not a list of checks** (§3.10, §7, ADR-014): rules are defined once as SQL predicates in a catalogue and checked at five levels (file, row, set, cross-feed and cross-layer, run); every run records row counts per table and proves they add up; rejects have an owner class, a lifecycle and automated replay.
- **Operability is part of the design, not an afterthought** (§3.2–§3.8): one entry point `SP_RUN_LOAD` with `INCREMENTAL` / `FULL` / `RANGE` modes and a dry run, run and step audit tables, a file registry, a rejects table with thresholds, a country control table with auto-onboarding and an on/off switch per country, warehouse sizing per mode, short Time Travel retention and zero-copy snapshots before big reloads, one run summary email per run plus immediate alerts for urgent events, and an event-driven start as soon as the day's files have landed (ADR-006 to ADR-012).

Why not Spark: Snowflake is the target warehouse; Snowflake scales compute elastically and does the heavy lifting in SQL. Spark is mentioned in the README as an alternative for pre-processing if files ever arrive in a shape Snowflake can't COPY. (ADR-001 in `docs/DECISIONS.md`.)

**Ingestion is a daily batch `COPY INTO`** (ADR-003): a Snowflake Tasks DAG (ADR-005) starts one run per `feed_date` once the day's files are in the stage. The run is **started by events** (ADR-012, §3.8): Azure Event Grid puts a message on a Storage Queue for each new file, a Snowflake notification integration auto-refreshes the stage's directory table, and a triggered task starts the DAG as soon as both feeds' `_SUCCESS` markers are in. A CRON run at the cut-off is the safety net. Snowpipe auto-ingest is a documented fallback, used only if files arrive continuously and must be loaded within minutes. Only the landing step changes in that case; Bronze onwards is identical.

**Landing is Azure Blob Storage (ADLS Gen2)** (ADR-004). The interface specification does not say where files live; this is our assumption (A-19). Layout:

```
skypoints-landing (container)
├── members/feed_date=YYYYMMDD/members_YYYYMMDD_HHMMSSTT.txt.gz
├── redemptions/feed_date=YYYYMMDD/redemptions_YYYYMMDD_HHMMSSTT.json.gz
└── processed/<feed>/feed_date=YYYYMMDD/   (moved after a successful run; lifecycle: hot → cool → archive → delete)
```

The files in `processed/` are the long-term archive of Bronze (§3.5): Bronze rows are purged after `RAW_KEEP_DAYS`, and any older `feed_date` is reloaded from these files (`SP_RUN_LOAD` mode `RANGE`/`FULL`).

Snowflake access, no secrets in SQL:

```sql
CREATE STORAGE INTEGRATION AZ_LANDING_INT TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE AZURE_TENANT_ID = '<tenant-id>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<account>.blob.core.windows.net/skypoints-landing/');
CREATE STAGE BRONZE.LANDING URL = 'azure://<account>.blob.core.windows.net/skypoints-landing/'
  STORAGE_INTEGRATION = AZ_LANDING_INT
  DIRECTORY = (ENABLE = TRUE AUTO_REFRESH = TRUE NOTIFICATION_INTEGRATION = 'AZ_LANDING_EVENTS_INT');  -- §3.8
CREATE FILE FORMAT BRONZE.FF_MEMBERS TYPE = CSV FIELD_DELIMITER = '|' SKIP_HEADER = 0 COMPRESSION = AUTO;
CREATE FILE FORMAT BRONZE.FF_REDEMPTIONS TYPE = JSON STRIP_OUTER_ARRAY = TRUE COMPRESSION = AUTO;
```

The storage integration's service principal gets the *Storage Blob Data Reader* role on the container (plus write access on `processed/`, since the finalizer task moves loaded files there). Locally, DuckDB reads `data/landing/` with the same folder layout, so the pipeline code only swaps the base path.

## 3. Architecture

```
 Source System (daily)
   ├── members_<YYYYMMDD>_<HHMMSSTT>.txt   (pipe-delimited, H + D records)
   └── redemptions_<YYYYMMDD>_<HHMMSSTT>.json (JSON / NDJSON)
            │
            ▼
 [1] Landing  ── Azure Blob Storage (ADLS Gen2): /members/feed_date=YYYYMMDD/, /redemptions/feed_date=YYYYMMDD/
            │      Snowflake STORAGE INTEGRATION + EXTERNAL STAGE @BRONZE.LANDING (ADR-004)
            │      Event Grid → Storage Queue → NOTIFICATION INTEGRATION → stage directory auto-refresh (ADR-012)
            │      stream on directory → triggered task T_FILE_ARRIVAL: day complete (_SUCCESS per feed)?
            │      → Snowflake Tasks root (CRON at cut-off = safety net) → batch COPY INTO per feed_date (prod)
            │      | DuckDB read_csv/read_json (local)
            │      (fallback: Snowpipe auto-ingest, ADR-003)
            ▼
 [2] BRONZE       BRONZE.MEMBER_PROFILE_RAW (all VARCHAR + lineage)   TRANSIENT, Time Travel 1 day,
                  BRONZE.REDEMPTION_RAW     (VARIANT + lineage)         rows purged after RAW_KEEP_DAYS
            │     file manifest: CTL.FILE_REGISTRY (checksum, header count, status → no double loads)
            ▼
 [3] SILVER       views: SILVER.V_MEMBER_CLEANSED, SILVER.V_REDEMPTION_FLAT
                    (trim, NULLs, dates, country aliases, Age, Stale_Member, DQ flags, read straight from Bronze)
            │     SILVER.STG_MEMBER  (staging: the run's member rows, typed, Age + Stale_Member, DQ flags;
            │                         TRANSIENT, no Time Travel, INSERT OVERWRITE on every run)
            │     DQ gate (rules from CTL.DQ_RULE, §7) → SILVER.REJECTS (reason code = DQ rule id, reject class),
            │       CTL.DQ_RESULTS, CTL.DQ_THRESHOLD; open rejects whose cause is fixed are replayed (§3.10)
            │     one SCD2 MERGE per run from STG_MEMBER (CTEs: dedup QUALIFY ROW_NUMBER → latest record wins → versions)
            ▼
                  SILVER.MEMBER_HISTORY  (SCD2: VALID_FROM, VALID_TO, IS_CURRENT; the only permanent member table)
                  SILVER.V_MEMBER_CURRENT (view: IS_CURRENT = TRUE → exactly one row per member)
                  SILVER.REDEMPTION      (dedup by txn_id, latest status wins)
                  PERMANENT, Time Travel 7 days, zero-copy snapshot before FULL/RANGE
            ▼
 [4] GOLD         GOLD.TABLE_INDIA, GOLD.TABLE_USA, ...  (tables, registered in CTL.COUNTRY_CONTROL)
                    loaded from V_MEMBER_CURRENT; only changed members are touched, movers change table
                    new valid ISO country → table auto-created; disabled country → rows HELD
                    publish checked in the same transaction: DQ-6, DQ-36 (= V_MEMBER_CURRENT per country), DQ-39 (flow balance)
                    daily ageing refresh: Age / Stale_Member rewritten only where they flip (FR-21, DQ-38)
                  GOLD.V_INDIA, ... (zero-storage country views over V_MEMBER_CURRENT, the documented alternative)
                  GOLD.V_MEMBER_HISTORY (full timeline incl. country moves), GOLD.VW_MEMBER_REDEMPTIONS
                  PERMANENT, Time Travel 11 days

 Control (CTL)    RUN_REQUEST, FEED_WATERMARK, PIPELINE_RUN, STEP_LOG, FILE_REGISTRY, COUNTRY_CONTROL,
                  DQ_RULE, COLUMN_SPEC, DQ_RESULTS, DQ_THRESHOLD, TABLE_STATS, AS_OF, PIPELINE_CONFIG,
                  SNAPSHOT_REGISTRY, NOTIFICATION_CONFIG, ALERT_LOG
```

Orchestration (production): **Snowflake Tasks** (ADR-005), one run per `feed_date`. Locally, the Python CLI runs the same steps in order.

#### 3.1 Snowflake Tasks DAG

```mermaid
flowchart LR
    arrival(["T_FILE_ARRIVAL - triggered by new files in the stage directory stream - day complete? queue INCREMENTAL request, EXECUTE TASK root"])
    root(["T_ROOT_DAILY - started by T_FILE_ARRIVAL, or CRON at cut-off as safety net - SP_START_RUN: take next CTL.RUN_REQUEST or INCREMENTAL, open CTL.PIPELINE_RUN, size warehouse, snapshot if FULL or RANGE"])
    loadMembers["T_LOAD_MEMBERS - register files in CTL.FILE_REGISTRY, COPY INTO BRONZE per feed_date folder"]
    loadRedemptions["T_LOAD_REDEMPTIONS - register files, COPY INTO BRONZE per feed_date folder"]
    stageTask["T_STAGE_MEMBERS - INSERT OVERWRITE SILVER.STG_MEMBER from the cleansing view for the run's feed dates - typed, Age, Stale_Member, DQ flags"]
    dqTask{"T_DQ_GATE - reads SILVER.STG_MEMBER and the redemption view - SILVER.REJECTS, DQ_RESULTS, thresholds, reconciliation - returns PUBLISH or DRY_RUN, fails the run if broken"}
    silverMembers["T_MERGE_SILVER_MEMBERS - WHEN gate = PUBLISH - onboard new countries, one SCD2 MERGE, latest record wins"]
    silverRedemptions["T_MERGE_SILVER_REDEMPTIONS - WHEN gate = PUBLISH - dedup by txn_id"]
    goldTask{"T_PUBLISH_GOLD - assert one current row per member, route changed members to enabled country tables, check Gold = current members per country and flow balance in the same transaction"}
    ageTask["T_REFRESH_DERIVED - rewrite Age and Stale_Member in Gold only where they flip on the as-of date, check freshness"]
    finalTask(["T_FINALIZE - always runs - close run, advance watermark, size warehouse down, move files, purge Bronze, drop old snapshots, write CTL.TABLE_STATS, expire, export and archive rejects, send run summary email"])

    arrival -.->|"EXECUTE TASK"| root
    root --> loadMembers & loadRedemptions
    loadMembers --> stageTask
    stageTask & loadRedemptions --> dqTask
    dqTask --> silverMembers & silverRedemptions
    silverMembers --> goldTask
    goldTask --> ageTask
    ageTask -.-> finalTask
    silverRedemptions -.-> finalTask
```

**How a run works**

0. Files land; Event Grid and the notification integration refresh the stage directory; the triggered task `T_FILE_ARRIVAL` registers the files and, once both feeds of a `feed_date` have their `_SUCCESS` marker, queues an `INCREMENTAL` request and runs `EXECUTE TASK T_ROOT_DAILY` (§3.8).
1. `T_ROOT_DAILY` is started by that event, or by its CRON schedule at the cut-off (`USING CRON 0 3 * * * UTC` = `FILES_CUTOFF_TIME`, to be agreed with the Source System) as a safety net. It calls `SP_START_RUN()`, which:
   - takes the oldest `QUEUED` row from `CTL.RUN_REQUEST` (written by `SP_RUN_LOAD`, §3.2). If there is none, it builds an `INCREMENTAL` request: every complete `feed_date` after `CTL.FEED_WATERMARK`;
   - checks each day's files are complete (both feeds' `_SUCCESS` markers, or the configured file count; §3.8). On the CRON path it first refreshes the stage directory for that date's paths, in case an event was missed;
   - opens a `CTL.PIPELINE_RUN` row (`RUN_ID`, mode, date range, country filter, dry-run flag, who requested it, task graph run id) with status `RUNNING`;
   - resizes `WH_PIPELINE` for the mode (§3.6) and, for `FULL` and `RANGE` (not dry runs), takes a zero-copy snapshot of Silver and Gold (§3.5);
   - passes `RUN_ID` to the children with `SYSTEM$SET_RETURN_VALUE`. Child procedures read the run's parameters from `CTL.PIPELINE_RUN`.
   - If no date is ready, it ends without starting children and the next schedule (or a retry) picks the date up.
2. The two COPY tasks run **in parallel**. Each reads only the run's `.../feed_date=YYYYMMDD/` folders into Bronze, after registering every file in `CTL.FILE_REGISTRY` and skipping duplicates (FR-14).
2b. `T_STAGE_MEMBERS` refills the staging table: `INSERT OVERWRITE INTO SILVER.STG_MEMBER SELECT ... FROM SILVER.V_MEMBER_CLEANSED` for the run's feed dates (§3.9). Every member row of the run lands there, clean or not, with `AGE`, `STALE_MEMBER`, `DQ_REJECT_REASON`, `DQ_WARNINGS` and `IS_HELD` set, so the gate and the MERGE read one materialised result instead of evaluating the cleansing view twice (FR-3 to FR-5). `INSERT OVERWRITE` empties and loads in one transaction, so a retry simply rebuilds it.
3. Every child task calls one stored procedure (`CALL SP_MERGE_SILVER_MEMBERS(:run_id)`, ...), so the SQL lives in versioned files, not inside task definitions. Each procedure writes one `CTL.STEP_LOG` row per step (FR-13).
4. `T_DQ_GATE` reads the run's member rows from `SILVER.STG_MEMBER` and its redemptions through `SILVER.V_REDEMPTION_FLAT`, writes `SILVER.REJECTS` and `CTL.DQ_RESULTS`, and raises an error when a blocking rule fails (DQ-25 reconciliation, DQ-29 reject threshold, or a FAIL_FILE rule). Snowflake then **does not run any downstream task**, so nothing reaches Silver or Gold. On success it returns `PUBLISH`, or `DRY_RUN` for a dry run. The Silver tasks have `WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('T_DQ_GATE') = 'PUBLISH'`, so a dry run stops here with its preview written (FR-12).
5. `T_MERGE_SILVER_MEMBERS` onboards new ISO countries, then runs **one SCD2 MERGE** from `SILVER.STG_MEMBER` (§3.9): it closes the current version of every changed member and inserts the new one. `T_PUBLISH_GOLD` then **asserts Silver is sound** (DQ-6: exactly one current row per member) and only then routes the changed members into the Gold country tables. If the assertion fails, Gold is not touched and the run fails; Silver can be rolled back from its snapshot or Time Travel. Inside the publish transaction it also checks **DQ-36** (each country table holds exactly the `V_MEMBER_CURRENT` rows of its country) and **DQ-39** (rows before + inserted − deleted = rows after, per table); a failure rolls the whole publish back, so consumers never see numbers that do not add up.
5b. `T_REFRESH_DERIVED` moves `CTL.AS_OF` to the run's date (never backwards) and rewrites `AGE` and `STALE_MEMBER` in the Gold tables **only for members whose value flips** on that date: a birthday, or a last flight that just crossed 90 days (FR-21). **DQ-38** then asserts that no Gold row is out of date.
6. `T_FINALIZE` is a **finalizer task** (`FINALIZE = T_ROOT_DAILY`): it always runs, success or failure. It closes the run in `CTL.PIPELINE_RUN`, advances `CTL.FEED_WATERMARK` (successful non-dry runs only), resizes the warehouse back, moves loaded files to `processed/`, purges Bronze rows older than `RAW_KEEP_DAYS`, drops expired snapshots, writes one `CTL.TABLE_STATS` row per table and country, handles rejects (expires old auto-retries, writes the source feedback file, archives closed rejects; §3.10), starts the root again if another request is `QUEUED` and, last, sends the **run summary email** (§3.7). The root's `ERROR_INTEGRATION` (Azure Event Grid notification integration) sends the immediate failure alert.
7. Root task settings: `TASK_AUTO_RETRY_ATTEMPTS = 2`, `SUSPEND_TASK_AFTER_NUM_FAILURES = 3`, `ALLOW_OVERLAPPING_EXECUTION = FALSE` (one run at a time). Tasks run on a dedicated warehouse `WH_PIPELINE` (auto-suspend after the run); serverless tasks are an option.

**Re-running and recovering**

- **Resume a failed run** from the failed task: `EXECUTE TASK T_ROOT_DAILY RETRY LAST;` (same `RUN_ID`).
- **Re-run or backfill dates**: `CALL SP_RUN_LOAD('RANGE', '2024-01-10', '2024-01-15');` (§3.2). The earlier `SP_RERUN('20240115')` stays as a one-line wrapper: `SP_RUN_LOAD('RANGE', d, d)`, and `reload => TRUE` maps to `force_reload => TRUE`.
- Re-runs are **idempotent**: the file registry and COPY load history skip files already loaded, the SCD2 MERGE only adds a version when a record is newer than the current one **and** its `RECORD_HASH` differs, and Gold uses MERGE, so running a range twice gives the same result.
- **Undo a bad publish**: `CALL SP_ROLLBACK_RUN(:run_id);` swaps the snapshot taken before that run back in (§3.5). Within the Time Travel window (7 days Silver, 11 days Gold), any table can also be cloned `AT(OFFSET => ...)` / `BEFORE(STATEMENT => ...)`.

**Local equivalent:** the Python CLI (`skypoints run --mode incremental|full|range --from ... --to ... [--dry-run]`) runs the same steps in the same order on DuckDB and writes the same `CTL` tables. It does not imitate the scheduler, warehouse sizing, Time Travel or clones (a snapshot locally is a copy of the DuckDB file).

SQL files: `sql/snowflake/03_ctl.sql` (control tables and seed config), `08_landing_events.sql` (notification integration, stage directory, stream, `T_FILE_ARRIVAL`, `SP_ON_FILES_ARRIVED`), `20_silver_views.sql` (cleansing views), `25_stage_members.sql` (`SP_STAGE_MEMBERS`: refill `SILVER.STG_MEMBER`), `40_merge_silver.sql` (SCD2 MERGE, redemptions), `50_publish_gold.sql` (Gold tables, country views, history view), `90_tasks.sql` (tasks, `SP_START_RUN`, `SP_FINALIZE`), `91_run_load.sql` (`SP_RUN_LOAD`, `SP_RERUN`, `SP_SET_COUNTRY_ENABLED`, `SP_ROLLBACK_RUN`), `92_notifications.sql` (email integration, `SP_SEND_RUN_SUMMARY`, alerts, resource monitor), `95_retention.sql` (retention settings, purge and snapshot procedures). Tasks are created **suspended**; `ALTER TASK ... RESUME` is a deployment step (children first, root last).

#### 3.2 Load control: one entry point, three modes, dry run (ADR-006)

```sql
CALL SP_RUN_LOAD(
  mode           => 'INCREMENTAL' | 'FULL' | 'RANGE',
  from_date      => '2024-01-10',   -- RANGE only (FULL: optional lower bound, default = first date in CTL.FILE_REGISTRY)
  to_date        => '2024-01-15',   -- RANGE only (FULL: default = watermark)
  country_code   => NULL,           -- optional: replay only one country (used when a country is re-enabled)
  force_reload   => FALSE,          -- TRUE: re-COPY files with FORCE = TRUE even if Bronze still has the rows
  dry_run        => FALSE);         -- TRUE: load Bronze + DQ + preview, publish nothing to Silver or Gold
```

`SP_RUN_LOAD` validates the arguments, inserts a `QUEUED` row into `CTL.RUN_REQUEST` with `REQUESTED_BY = CURRENT_USER()` and calls `EXECUTE TASK T_ROOT_DAILY`. Scheduled runs need no request: the root builds an `INCREMENTAL` one.

| Mode | Dates processed | Bronze source | Silver / Gold effect | Typical use |
|---|---|---|---|---|
| `INCREMENTAL` (default, event-driven) | Every complete `feed_date` > `CTL.FEED_WATERMARK`, oldest first (catches up after an outage) | COPY from `members/` and `redemptions/` | SCD2 MERGE adds a version for each changed member; Gold updates changed members only | Daily run |
| `RANGE` | `from_date` .. `to_date` | Bronze rows if still kept (`RAW_KEEP_DAYS`), otherwise re-COPY from `processed/` with `FORCE = TRUE`; always re-COPY if `force_reload` | The same idempotent SCD2 MERGE over the window: versions newer than the current one are added in date order | Late or corrected files, backfill, replay a re-enabled country |
| `FULL` | All dates (or `from_date` .. `to_date`) | Re-COPY from `processed/` | Rebuilds `SILVER.MEMBER_HISTORY` (every version, in business order), `SILVER.REDEMPTION` and the Gold tables into `*_BUILD` tables, then `ALTER TABLE ... SWAP WITH` (readers never see a half-built table). Snapshot taken first | Logic change (e.g. new "latest" rule), disaster recovery |

**Why a range is still one set-based pass.** "Latest record wins" orders records by (`LAST_FLIGHT_DATE`, `FEED_DATE`, `SOURCE_LINE_NO`). For the current row that is a plain maximum, so the order in which days are processed does not matter. For the history, the MERGE keeps, per member and per `feed_date`, the latest record of that day, then keeps only those that are newer than **every earlier candidate and the current version** (a running maximum, `MAX(...) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE ROWS UNBOUNDED PRECEDING)`) and whose `RECORD_HASH` differs from the one before. The survivors become versions in date order, each closed by the next one. No loop over days is needed (§3.9). Redemptions work the same way (latest `FEED_DATE` per `TXN_ID`).

**Caveats, stated up front:**
- A `RANGE` adds versions; it cannot **retract** one. If a bad file gave a member a wrong, *newer* record, replaying corrected files will not remove it, because the bad version is still the latest. To retract: roll back to the snapshot (or a Time Travel clone) from before the bad run, then `RANGE` forward; or run `FULL`.
- Silver history is **as the pipeline learned it**: a late file whose records are older than a member's current version does not insert versions into the past. `FULL` rebuilds the history in business order if a late file must be reflected exactly.
- A member whose latest record **predates the window** is untouched by a `RANGE` (correct, but worth saying when someone expects a "refresh" to reset everything).
- `FULL` needs the files in hot or cool storage. Files already in the Azure **archive** tier must be rehydrated first (hours); `SP_RUN_LOAD` checks this and fails fast with the list of archived files.

**Dry run:** the run loads Bronze, refills `SILVER.STG_MEMBER`, runs every DQ rule and threshold on it, then writes a preview to `CTL.STEP_LOG` (rows per country, rejects by reason, members that would get a new version or move country, new countries that would be onboarded) and stops. Files are registered with status `VALIDATED`; the next real run with the same checksums reuses those Bronze rows instead of loading again. No watermark change, no snapshot, no table creation.

Control tables used here (DDL in §5.3): `CTL.RUN_REQUEST`, `CTL.FEED_WATERMARK`, `CTL.PIPELINE_RUN`.

```sql
-- SP_START_RUN (sketch): pick the request or build the INCREMENTAL one
LET req RESULTSET := (SELECT * FROM CTL.RUN_REQUEST WHERE STATUS = 'QUEUED'
                      ORDER BY REQUESTED_AT LIMIT 1);
-- no request → INCREMENTAL from the watermark
SELECT DATEADD(day, 1, MIN(LAST_FEED_DATE)) INTO :from_date
  FROM CTL.FEED_WATERMARK;                         -- slowest feed decides
INSERT INTO CTL.PIPELINE_RUN (RUN_ID, MODE, FROM_FEED_DATE, TO_FEED_DATE, COUNTRY_FILTER, DRY_RUN,
       STATUS, REQUESTED_BY, TRIGGER_TYPE, TASK_GRAPH_RUN_ID, STARTED_AT)
VALUES (:run_id, :mode, :from_date, :to_date, :country, :dry_run, 'RUNNING', :requested_by,
        IFF(:req_id IS NULL, 'SCHEDULE', 'MANUAL'),
        SYSTEM$TASK_RUNTIME_INFO('CURRENT_TASK_GRAPH_RUN_GROUP_ID'), CURRENT_TIMESTAMP());

-- SP_FINALIZE (sketch): advance the watermark only on a successful real run, never backwards
MERGE INTO CTL.FEED_WATERMARK w
USING (SELECT FEED_TYPE, MAX(FEED_DATE) AS D FROM CTL.FILE_REGISTRY
       WHERE RUN_ID = :run_id AND STATUS = 'LOADED' GROUP BY FEED_TYPE) r
ON w.FEED_TYPE = r.FEED_TYPE
WHEN MATCHED AND r.D > w.LAST_FEED_DATE AND :mode = 'INCREMENTAL'
  THEN UPDATE SET LAST_FEED_DATE = r.D, LAST_RUN_ID = :run_id, UPDATED_AT = CURRENT_TIMESTAMP();
```

#### 3.3 Run audit, file registry, rejects (ADR-007)

- **`CTL.PIPELINE_RUN`**: one row per run: mode, date range, country filter, dry run, status (`QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `ROLLED_BACK`), who requested it and how (schedule, manual, retry), start/end time, warehouse size used, snapshot id, error message, totals.
- **`CTL.STEP_LOG`**: one row per step (and per feed / country where it matters): rows read, inserted, updated, deleted, rejected, held, the step's `QUERY_ID` (to open the query profile) and timing. Row counts come from the DML result: `SELECT "number of rows inserted", "number of rows updated" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))` after a MERGE.
- **`CTL.TABLE_STATS`**: one row per run, table and country: rows before, inserted, updated, deleted, rows after, whether the flow balances (DQ-39), and a small profile of the run's rows (stale %, null % of key columns). It answers "how big is each table now, and does today's number make sense?" (§3.10).
- **`CTL.FILE_REGISTRY`**: one row per file: name, path, feed, `feed_date`, size, checksum, expected row count from the `H` header (or trailer / manifest, Q-21), rows loaded, status (`REGISTERED`, `VALIDATED`, `LOADED`, `DUPLICATE`, `SUPERSEDED`, `FAILED`), `RUN_ID`. It prevents double loads (same checksum already `LOADED` → `DUPLICATE`, skipped) and lets DQ-12/DQ-25 reconcile the header count against loaded rows. A file with a known name but a **new** checksum is a re-send: it is held with an alert unless the run is a `RANGE` with `force_reload`.
- **`SILVER.REJECTS`**: one table for both feeds. A bad row is quarantined with its raw content, `REASON_CODE` (= DQ rule id, catalogued in `CTL.DQ_RULE`) and detail, instead of failing the load. Each reject carries a class from its rule (`AUTO_RETRY`, `CONFIG_FIX`, `SOURCE_FIX`) and a status lifecycle; rows are replayed, sent back to the source, expired or archived by procedures, never edited by hand (§3.10).
- **Thresholds** live in `CTL.DQ_THRESHOLD` (per feed, optionally per country or rule): e.g. "fail the run if more than 1% of member rows are rejected". The DQ gate compares `rejected / received` and raises DQ-29.

```sql
-- Register this run's files from the stage directory (checksum + size), skip duplicates
-- Normally the directory is already current (auto-refresh, §3.8); this manual refresh is the safety net
ALTER STAGE BRONZE.LANDING REFRESH SUBPATH = 'members/feed_date=20240115/';
MERGE INTO CTL.FILE_REGISTRY f
USING (SELECT RELATIVE_PATH, SIZE, COALESCE(MD5, ETAG) AS CHECKSUM
       FROM DIRECTORY(@BRONZE.LANDING)
       WHERE RELATIVE_PATH LIKE 'members/feed_date=20240115/%') d
ON f.CHECKSUM = d.CHECKSUM AND f.STATUS = 'LOADED'
WHEN MATCHED THEN UPDATE SET LAST_SEEN_RUN_ID = :run_id                  -- already loaded: skip
WHEN NOT MATCHED THEN INSERT (FILE_ID, FEED_TYPE, FILE_PATH, FILE_NAME, FEED_DATE, FILE_SIZE, CHECKSUM, STATUS, RUN_ID)
  VALUES (UUID_STRING(), 'MEMBER', d.RELATIVE_PATH, SPLIT_PART(d.RELATIVE_PATH, '/', -1),
          '2024-01-15', d.SIZE, d.CHECKSUM, 'REGISTERED', :run_id);

-- Load only the registered files of this run (explicit FILES list, built from the registry)
COPY INTO BRONZE.MEMBER_PROFILE_RAW FROM @BRONZE.LANDING/members/feed_date=20240115/
  FILES = (/* names from CTL.FILE_REGISTRY WHERE RUN_ID = :run_id AND STATUS = 'REGISTERED' */)
  FILE_FORMAT = BRONZE.FF_MEMBERS ON_ERROR = CONTINUE;

-- Threshold check in the DQ gate
SELECT t.FEED_TYPE, s.REJECTED / NULLIF(s.RECEIVED, 0) * 100 AS REJECT_PCT, t.MAX_REJECT_PCT
FROM CTL.DQ_THRESHOLD t JOIN run_totals s USING (FEED_TYPE)
WHERE s.RECEIVED >= t.MIN_ROWS AND REJECT_PCT > t.MAX_REJECT_PCT AND t.ACTION = 'FAIL_RUN';
-- any row → raise DQ-29, the gate fails, nothing reaches Silver or Gold
```

#### 3.4 Country control: auto-onboarding and an on/off switch per country (ADR-008)

`CTL.COUNTRY_CONTROL` is the one place that says which country tables exist and which are being loaded. It replaces the earlier `REF.COUNTRY` (its aliases and table names move here). `REF.ISO_COUNTRY` holds the full ISO-3166 list (alpha-2, alpha-3, English short name) as seed data.

**Auto-onboarding a new country.** When a cleansed row's country is not in `CTL.COUNTRY_CONTROL`:
1. If it matches an ISO alpha-3 or alpha-2 code (or the name) in `REF.ISO_COUNTRY`, the publish phase calls `SP_ONBOARD_COUNTRIES(:run_id)`: it inserts the country into `CTL.COUNTRY_CONTROL` (`AUTO_CREATED = TRUE`, `IS_ENABLED` = config `AUTO_ENABLE_NEW_COUNTRY`, default `TRUE`), runs `CREATE TABLE IF NOT EXISTS GOLD.TABLE_<NAME> LIKE GOLD.TABLE_TEMPLATE` (inherits the schema's 11-day retention) and `CREATE VIEW GOLD.V_<NAME>` over `SILVER.V_MEMBER_CURRENT`, grants the country role, and raises an informational alert (DQ-27). The rows are then routed in the same run.
2. If it is not a valid ISO code (`PHIL`, `XX`, typos), it is **not** onboarded: the row goes to `SILVER.REJECTS` with DQ-9. This guard stops a typo from creating a table. A person adds an alias (`PHIL` → `PHL`) and replays with `RANGE`.
3. A dry run only reports "would onboard" and creates nothing.

**Switching a country off for a few days.** `CALL SP_SET_COUNTRY_ENABLED('PHL', FALSE, until_date => '2024-01-20', reason => 'source sent bad PHL data');`

| While a country is disabled | Behaviour |
|---|---|
| Rows whose **new** country is the disabled one | Cleansed and validated as usual, then left out of the Silver MERGE (`IS_HELD` in the cleansing view). They stay in Bronze and do not reach Silver or Gold. Counted as `ROWS_HELD` in `CTL.STEP_LOG` and in reconciliation (received = loaded + rejected + held) |
| A member **leaving** the disabled country (new record for another country) | Processed normally, including the delete from the disabled country's table. The "one country per member" invariant wins over the switch |
| The disabled country's Gold table and view | Left as they were; still readable |
| Redemptions | Not affected (they have no country; the join view uses the member's current country) |
| Held rows | Stay in Bronze until `RAW_KEEP_DAYS`; after that the replay re-COPYs them from `processed/`, so nothing is lost |

**Switching it back on.** `CALL SP_SET_COUNTRY_ENABLED('PHL', TRUE);` sets the flag and queues `SP_RUN_LOAD('RANGE', disabled_from, watermark, country_code => 'PHL')`, which publishes the held rows through the same SCD2 MERGE. If `until_date` is set, `SP_START_RUN` re-enables the country automatically on that date. Every change is stamped in `CTL.COUNTRY_CONTROL` (`UPDATED_BY`, `UPDATED_AT`, `DISABLED_REASON`).

```sql
-- SP_ONBOARD_COUNTRIES (sketch)
INSERT INTO CTL.COUNTRY_CONTROL (COUNTRY_CODE, COUNTRY_NAME, TARGET_TABLE, ALIASES, IS_ENABLED,
                                 AUTO_CREATED, CREATED_BY_RUN_ID, CREATED_AT)
SELECT DISTINCT i.ALPHA3, i.SHORT_NAME,
       'TABLE_' || REGEXP_REPLACE(UPPER(i.SHORT_NAME), '[^A-Z0-9]+', '_'),
       ARRAY_CONSTRUCT(i.ALPHA2, i.ALPHA3), :auto_enable, TRUE, :run_id, CURRENT_TIMESTAMP()
FROM SILVER.STG_MEMBER s
JOIN REF.ISO_COUNTRY i ON UPPER(s.COUNTRY_RAW) IN (i.ALPHA3, i.ALPHA2, UPPER(i.SHORT_NAME))
WHERE s.FEED_DATE BETWEEN :from_date AND :to_date
  AND NOT EXISTS (SELECT 1 FROM CTL.COUNTRY_CONTROL c WHERE c.COUNTRY_CODE = i.ALPHA3);
-- then, for each new row: EXECUTE IMMEDIATE 'CREATE TABLE IF NOT EXISTS GOLD.' || target_table
--                                          || ' LIKE GOLD.TABLE_TEMPLATE';
-- then resolve the staged rows of the new countries, so the MERGE picks them up:
--   UPDATE SILVER.STG_MEMBER s SET COUNTRY_CODE = c.COUNTRY_CODE, IS_HELD = NOT c.IS_ENABLED
--   FROM CTL.COUNTRY_CONTROL c
--   WHERE s.COUNTRY_CODE IS NULL AND c.CREATED_BY_RUN_ID = :run_id
--     AND ARRAY_CONTAINS(s.COUNTRY_RAW::VARIANT, c.ALIASES);

-- Held rows: the cleansing view flags them (IS_HELD, carried into SILVER.STG_MEMBER), the Silver MERGE skips them
--   IS_HELD = COALESCE(NOT c.IS_ENABLED, FALSE)   -- c = CTL.COUNTRY_CONTROL joined on COUNTRY_CODE
```

#### 3.5 Retention, Time Travel and snapshots (ADR-009, ADR-013)

Time Travel and Fail-safe are charged as storage of the micro-partitions a change replaces. A table rewritten by a daily MERGE keeps paying for every replaced partition for its whole retention window, so each layer gets the shortest window its recovery needs, and data that can be rebuilt is not protected twice:

| Layer | Table type | Time Travel | Fail-safe | Why |
|---|---|---|---|---|
| `BRONZE` | **Transient** | **1 day** | none | Can always be reloaded from the files in the stage; rows purged after `RAW_KEEP_DAYS` (default 7). 1 day is the transient maximum, and more would need a permanent table plus 7 days of Fail-safe: not worth it for reloadable data |
| `SILVER` (member history, redemptions, rejects) | Permanent | **7 days** | 7 days (fixed by Snowflake) | The source of truth: the history cannot be rebuilt once old files have been deleted. Only one stored copy of each member version |
| `SILVER.STG_MEMBER` (staging) | **Transient** | **0 days** | none | Run-scoped working table, emptied and refilled by every run from Bronze; nothing in it needs recovering |
| `GOLD` (country tables) | Permanent | **11 days** | 7 days (fixed) | What consumers read; a longer window lets them see or restore what a table looked like over the last week and a half. Gold can also be rebuilt from `SILVER.V_MEMBER_CURRENT` at any time, which is why it does not need more |
| `GOLD` views | Views | — | — | No storage at all |
| `SILVER.REJECTS` | Permanent | 7 days | 7 days | Open rejects stay until replayed, superseded, expired or ignored; closed rejects and anything older than `REJECTS_KEEP_DAYS` (default 90) are unloaded to Blob `archive/rejects/` as Parquet and deleted (§3.10) |
| `CTL` | Permanent | 7 days | 7 days | Small; audit trail. `CTL.TABLE_STATS` keeps `STATS_KEEP_DAYS` (default 400) for year-on-year trends |
| Snapshots (`SNAP` schema) | Zero-copy clones (permanent) | 0 | — | Dropped after `SNAPSHOT_KEEP_DAYS` (default 7) |
| Files in Blob | — | — | — | Lifecycle: `processed/` hot → cool after 7 days → archive after 90 days → delete per retention policy (Q-17) |

Time Travel above 1 day needs Snowflake **Enterprise** edition and a permanent table (A-21). Fail-safe (7 days) is fixed for permanent tables and cannot be turned off; it is part of the cost of Silver and Gold. Snapshots are permanent clones with no Time Travel, so `SWAP WITH` exchanges two tables of the same type; they cost nothing until the source changes, plus 7 days of Fail-safe on what they alone hold once dropped. Inside the 7-day window a Time Travel clone (`CLONE ... AT (TIMESTAMP => run start)`) gives the same rollback without a snapshot.

```sql
CREATE TRANSIENT SCHEMA BRONZE DATA_RETENTION_TIME_IN_DAYS = 1;
CREATE SCHEMA SILVER DATA_RETENTION_TIME_IN_DAYS = 7;
CREATE SCHEMA GOLD   DATA_RETENTION_TIME_IN_DAYS = 11;
CREATE SCHEMA CTL    DATA_RETENTION_TIME_IN_DAYS = 7;
CREATE SCHEMA SNAP   DATA_RETENTION_TIME_IN_DAYS = 0;   -- permanent, so a SWAP keeps the table type

-- Purge Bronze after N days (files in processed/ are the archive); called by T_FINALIZE
DELETE FROM BRONZE.MEMBER_PROFILE_RAW
 WHERE FEED_DATE < DATEADD(day, -:raw_keep_days, CURRENT_DATE());

-- Snapshot before FULL / RANGE (zero-copy: no data is copied until the source changes)
CREATE TABLE SNAP.MEMBER_HISTORY_R20240115_001 CLONE SILVER.MEMBER_HISTORY;
CREATE TABLE SNAP.REDEMPTION_R20240115_001     CLONE SILVER.REDEMPTION;
CREATE TABLE SNAP.TABLE_INDIA_R20240115_001    CLONE GOLD.TABLE_INDIA;   -- loop over CTL.COUNTRY_CONTROL
INSERT INTO CTL.SNAPSHOT_REGISTRY (RUN_ID, SOURCE_TABLE, SNAPSHOT_TABLE, CREATED_AT, EXPIRES_AT)
  VALUES (:run_id, 'SILVER.MEMBER_HISTORY', 'SNAP.MEMBER_HISTORY_R20240115_001',
          CURRENT_TIMESTAMP(), DATEADD(day, :snapshot_keep_days, CURRENT_TIMESTAMP()));

-- SP_ROLLBACK_RUN(:run_id): instant, metadata-only
ALTER TABLE SILVER.MEMBER_HISTORY SWAP WITH SNAP.MEMBER_HISTORY_R20240115_001;
-- ... same for SILVER.REDEMPTION and each Gold table; PIPELINE_RUN.STATUS = 'ROLLED_BACK'
```

Clones share storage with their source only until the source changes, so a snapshot costs roughly the data the reload rewrites, for as long as it is kept. That is why snapshots expire.

#### 3.6 Partition-aware processing and warehouse sizing (ADR-010)

- **Every step touches only the run's dates.** COPY reads only `feed_date=YYYYMMDD/` folders. The Silver cleansing views are always queried with `FEED_DATE BETWEEN :from AND :to` (and `RUN_ID`), which prunes Bronze micro-partitions because rows arrive in `feed_date` order. Gold publishing reads only members that got a new version in this run (`LAST_RUN_ID = :run_id` in `SILVER.MEMBER_HISTORY`).
- **Clustering** on large tables: `SILVER.MEMBER_HISTORY` uses `CLUSTER BY (COUNTRY_CODE, FEED_DATE)` and `SILVER.REJECTS` uses `CLUSTER BY (REASON_CODE, FEED_DATE)`, because replay, export and the steward's summary all filter by rule and date (low cardinality first, as Snowflake recommends). Bronze has no clustering key: natural load order already groups it by `FEED_DATE`, and automatic reclustering would cost credits on data purged within days. Gold tables hold one country, so they cluster by `FEED_DATE` only once they pass about 1 TB. Clustering health is checked with `SYSTEM$CLUSTERING_INFORMATION` and the "partitions scanned / total" of each step's `QUERY_ID` in `CTL.STEP_LOG`.
- **Warehouse sizing per mode**: `SP_START_RUN` reads the size for the run's mode from `CTL.PIPELINE_CONFIG` and resizes `WH_PIPELINE`; `T_FINALIZE` (which always runs) sets it back. Because `WH_PIPELINE` is dedicated and runs are not allowed to overlap, a resize never affects other workloads.

```sql
-- CTL.PIPELINE_CONFIG: WH_SIZE_INCREMENTAL = 'MEDIUM', WH_SIZE_RANGE = 'LARGE', WH_SIZE_FULL = 'XLARGE', WH_SIZE_BASE = 'MEDIUM'
EXECUTE IMMEDIATE 'ALTER WAREHOUSE WH_PIPELINE SET WAREHOUSE_SIZE = ''' || :size || ''' WAIT_FOR_COMPLETION = TRUE';
-- in SP_FINALIZE
EXECUTE IMMEDIATE 'ALTER WAREHOUSE WH_PIPELINE SET WAREHOUSE_SIZE = ''' || :base_size || '''';
```

Sizes are starting points to tune from the step timings in `CTL.STEP_LOG`. A larger size helps the big COPY and MERGE steps; it does not help small steps, which is why the daily run stays at the base size.

#### 3.7 Notifications: one run summary email per run, immediate alerts only for urgent events (ADR-011)

**Principle:** people get **one consolidated summary email for every run**, success or failure, and an **immediate alert only when someone has to act now**. Everything else is grouped into the summary, so the inbox is not flooded and nothing important is missed.

**Immediate alerts (sent at once, on their own, whatever the summary says):**

| Event | Detected by | Why it can't wait for the summary |
|---|---|---|
| Run failed or blocked: a step error, task retries exhausted, or the DQ gate blocks publishing (DQ-6, DQ-25, DQ-29, FAIL_FILE) | Task `ERROR_INTEGRATION` + an alert on `CTL.PIPELINE_RUN` | Country tables are stale until someone fixes it |
| Files missing by the cut-off time (`FILES_CUTOFF_TIME`) | Snowflake `ALERT` on the stage directory / `CTL.FILE_REGISTRY` | No files means no run, and no run means **no summary email**: silence must not look like success |
| Run overdue: no `SUCCEEDED` run for the expected `feed_date` by `RUN_SLA_TIME` | Snowflake `ALERT` on `CTL.PIPELINE_RUN` | Catches hung runs and a suspended root task |
| Cost spike | **Resource Monitor** on `WH_PIPELINE` (notify at 80%, 100% of the credit quota) | Runaway FULL/RANGE runs or a wrong warehouse size |

**Run summary email (sent by `T_FINALIZE` at the end of every run, dry runs included):**

| Section | Content |
|---|---|
| Header | Overall status ✅ / ⚠ / ❌, `RUN_ID`, mode, date range, country filter, dry run, triggered by, start, end, duration |
| Files | Per feed: files loaded, duplicates skipped, re-sends held, `H` header count vs loaded rows (match / mismatch) |
| Per country | Rows read, inserted, updated, moved in / out, rejected, held, the country's enabled flag, and **rows in the Gold table after the run** against its 7-day trend (`CTL.TABLE_STATS`) |
| Data quality | Reject % per feed against the soft (warning) and hard (fail) limits in `CTL.DQ_THRESHOLD`; top 5 reject reasons with counts; flow balance and Gold-vs-Silver checks (DQ-36, DQ-39); rejects replayed, sent to source, expired |
| Warnings | New countries onboarded; **daily reminder of every disabled country** (with `DISABLED_REASON` and `until_date`); volume ±30% vs the 7-day average per feed and per country (`VOLUME_DEVIATION_PCT`); orphan redemptions; **reject backlog** by class with the oldest open reject against `REJECT_SLA_DAYS`; a DQ rule **firing for the first time** |
| Cost | Warehouse and size used, credits consumed by the run (from `WAREHOUSE_METERING_HISTORY` / query history of the run's queries) |
| State | Watermark before → after, snapshot taken (name, expiry), retention purges done |

**Status rule:** any critical item (failed step, blocked gate, hard limit breached) ⇒ ❌; else any warning (soft limit, volume deviation, new or disabled country, header mismatch on a WARN rule) ⇒ ⚠; else ✅. The status goes in the subject line: `[SkyPoints] ⚠ INCREMENTAL 2024-01-15 – 2 warnings`.

**Implementation**

- `CTL.NOTIFICATION_CONFIG` decides who gets what: one row per event (`RUN_SUMMARY`, `RUN_FAILED`, `FILES_MISSING`, `RUN_OVERDUE`, `COST_SPIKE`), severity, channel (`EMAIL`, or a webhook/queue integration later), recipients, enabled flag. No addresses in code.
- `CTL.ALERT_LOG` records every alert sent: event, alert key (e.g. `FILES_MISSING:2024-01-15`), severity, first sent, last sent, status `OPEN` / `RESOLVED`. It gives **dedupe** (an open alert is not resent more often than `ALERT_REPEAT_HOURS`) and a **recovery notice** ("files for 2024-01-15 arrived at 03:40, run SUCCEEDED") when the condition clears.
- `SP_SEND_RUN_SUMMARY(:run_id)` builds an HTML email from `CTL.PIPELINE_RUN`, `CTL.STEP_LOG`, `CTL.FILE_REGISTRY`, `CTL.DQ_RESULTS`, `CTL.COUNTRY_CONTROL` and sends it with `SYSTEM$SEND_EMAIL` through an email notification integration. It is the last step of `T_FINALIZE`, so it runs on failure too.
- Snowflake **`ALERT`** objects run the time-based checks (files missing, overdue) on a schedule; the run-failed alert comes from the task's `ERROR_INTEGRATION` and from the finalizer.
- The local runtime prints the same summary to the console (`skypoints report`) instead of emailing it.

```sql
CREATE NOTIFICATION INTEGRATION SKYPOINTS_EMAIL_INT TYPE = EMAIL ENABLED = TRUE
  ALLOWED_RECIPIENTS = ('data-eng-oncall@example.com', 'loyalty-ops@example.com');

-- End of SP_FINALIZE
CALL SP_SEND_RUN_SUMMARY(:run_id);   -- builds subject + HTML body, then:
-- CALL SYSTEM$SEND_EMAIL('SKYPOINTS_EMAIL_INT', :recipients, :subject, :html_body, 'text/html');

-- Immediate alert: files missing at the cut-off (runs every 15 minutes)
CREATE ALERT CTL.A_FILES_MISSING WAREHOUSE = WH_OPS SCHEDULE = '15 MINUTE'
  IF (EXISTS (
        SELECT 1 FROM CTL.FEED_WATERMARK w
        WHERE CURRENT_TIME() > (SELECT VALUE::TIME FROM CTL.PIPELINE_CONFIG WHERE KEY = 'FILES_CUTOFF_TIME')
          AND w.LAST_FEED_DATE < DATEADD(day, -1, CURRENT_DATE())          -- yesterday's feed not loaded
          AND NOT EXISTS (SELECT 1 FROM CTL.FILE_REGISTRY f
                          WHERE f.FEED_TYPE = w.FEED_TYPE
                            AND f.FEED_DATE = DATEADD(day, -1, CURRENT_DATE()))))
  THEN CALL CTL.SP_RAISE_ALERT('FILES_MISSING', TO_CHAR(DATEADD(day, -1, CURRENT_DATE()), 'YYYY-MM-DD'));
-- SP_RAISE_ALERT: look up CTL.NOTIFICATION_CONFIG, skip if an OPEN alert with this key was sent
-- within ALERT_REPEAT_HOURS, send, write CTL.ALERT_LOG. A twin check marks it RESOLVED and sends the recovery notice.

-- Cost spike
CREATE RESOURCE MONITOR RM_PIPELINE WITH CREDIT_QUOTA = 500 FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY ON 100 PERCENT DO NOTIFY;
ALTER WAREHOUSE WH_PIPELINE SET RESOURCE_MONITOR = RM_PIPELINE;
```

The quota, cut-off time, SLA time and volume threshold are placeholders to agree with the business (Q-22).

#### 3.8 Event-driven start: Event Grid → Storage Queue → auto-refreshed stage → triggered task (ADR-012)

The run starts **when the day's files have landed**, not at a guessed clock time. A CRON run at the cut-off stays as a safety net.

```
Source System writes   members/feed_date=20240115/part-0001.txt.gz … part-0042.txt.gz, then _SUCCESS
        │  BlobCreated (PutBlob / PutBlockList / FlushWithClose)
        ▼
Azure Event Grid subscription  (filter: subject begins with …/blobs/members/ or …/blobs/redemptions/)
        ▼
Azure Storage Queue  skypoints-landing-events
        ▼
Snowflake NOTIFICATION INTEGRATION AZ_LANDING_EVENTS_INT (TYPE = QUEUE, AZURE_STORAGE_QUEUE)
        ▼
@BRONZE.LANDING directory table auto-refreshes (DIRECTORY = (ENABLE, AUTO_REFRESH))
        ▼
Stream BRONZE.LANDING_FILES_STREAM on the stage → triggered task T_FILE_ARRIVAL (WHEN SYSTEM$STREAM_HAS_DATA)
        ▼  SP_ON_FILES_ARRIVED: register files in CTL.FILE_REGISTRY, check the feed_date is complete
        ▼  complete → queue an INCREMENTAL CTL.RUN_REQUEST and EXECUTE TASK T_ROOT_DAILY
Existing batch DAG (§3.1): COPY INTO per feed_date → Bronze → DQ gate → Silver SCD2 MERGE → Gold
```

**When is a day complete?** (resolves the open point of ADR-003 and Q-14) A `feed_date` is complete when **both feeds** have their completion marker:
1. **Default: a `_SUCCESS` marker** that the Source System writes in `<feed>/feed_date=YYYYMMDD/` **after** its last data file. Optional content: the file count and total record count, which feed `CTL.FILE_REGISTRY.EXPECTED_ROWS` and DQ-12.
2. **Fallback, if the source cannot write a marker:** the expected file count per feed from `CTL.PIPELINE_CONFIG` (`EXPECTED_FILES_MEMBER`, `EXPECTED_FILES_REDEMPTION`), plus a quiet period (`QUIET_MINUTES`, default 15) with no new file for that date.
3. **Never** a partial day: until both feeds are complete, nothing is loaded. At the cut-off (`FILES_CUTOFF_TIME`) the CRON safety-net run starts, finds the day incomplete, does nothing, and the `FILES_MISSING` alert (§3.7) fires. Loading a partial day needs a person: `SP_RUN_LOAD('RANGE', d, d)` after checking the files.

**Why events and a batch COPY, not Snowpipe:** the events only *start* the run. Loading stays one batch `COPY INTO` per `feed_date` (ADR-003), so each day is still one `RUN_ID`, one reconciliation and one summary email. The same Event Grid → queue → notification integration pattern is what Snowpipe auto-ingest would use, so switching to the Snowpipe fallback later means adding a pipe (`AUTO_INGEST = TRUE`, with its own queue and integration, because Snowflake advises one notification integration per queue). Nothing after Bronze changes.

**Safety nets for missed events:** Event Grid retries delivery for up to 24 hours, and the queue holds messages for 7 days. On top of that:
- `T_ROOT_DAILY` keeps its CRON schedule at the cut-off and runs `ALTER STAGE BRONZE.LANDING REFRESH SUBPATH = '<feed>/feed_date=<d>/'` before checking completeness, so a missed event can only delay a run, never skip it.
- `RUN_OVERDUE` and `FILES_MISSING` alerts (§3.7) catch anything left.
- If `T_ROOT_DAILY` is still running when a new day completes, the request stays `QUEUED`; `T_FINALIZE` starts the root again when it finds a queued request.

```sql
-- 1. Azure (once, Azure CLI): queue + Event Grid subscription on the landing storage account
--    az storage queue create --name skypoints-landing-events --account-name <queue-account>
--    az eventgrid event-subscription create --source-resource-id <landing-account-id> \
--      --name skypoints-landing-to-snowflake --endpoint-type storagequeue \
--      --endpoint <queue-account-id>/queueservices/default/queues/skypoints-landing-events \
--      --included-event-types Microsoft.Storage.BlobCreated Microsoft.Storage.BlobDeleted \
--      --advanced-filter data.api stringin CopyBlob PutBlob PutBlockList FlushWithClose DeleteBlob DeleteFile \
--      --advanced-filter subject stringbeginswith \
--          /blobServices/default/containers/skypoints-landing/blobs/members/ \
--          /blobServices/default/containers/skypoints-landing/blobs/redemptions/
--    (processed/ is excluded: moving loaded files must not trigger runs)

-- 2. Snowflake notification integration on that queue (no keys: Azure consent + RBAC)
CREATE NOTIFICATION INTEGRATION AZ_LANDING_EVENTS_INT
  ENABLED = TRUE TYPE = QUEUE NOTIFICATION_PROVIDER = AZURE_STORAGE_QUEUE
  AZURE_STORAGE_QUEUE_PRIMARY_URI = 'https://<queue-account>.queue.core.windows.net/skypoints-landing-events'
  AZURE_TENANT_ID = '<tenant-id>';
-- DESC NOTIFICATION INTEGRATION → open AZURE_CONSENT_URL, then grant the Snowflake service principal
-- "Storage Queue Data Contributor" on the queue (Message Processor is not enough).

-- 3. Stage with an auto-refreshed directory table (replaces the plain stage in §2)
CREATE OR REPLACE STAGE BRONZE.LANDING
  URL = 'azure://<account>.blob.core.windows.net/skypoints-landing/'
  STORAGE_INTEGRATION = AZ_LANDING_INT
  DIRECTORY = (ENABLE = TRUE AUTO_REFRESH = TRUE NOTIFICATION_INTEGRATION = 'AZ_LANDING_EVENTS_INT');
ALTER STAGE BRONZE.LANDING REFRESH;            -- one initial refresh after creation

-- 4. Stream on the directory table + triggered task (runs only when files arrive; serverless)
CREATE STREAM BRONZE.LANDING_FILES_STREAM ON STAGE BRONZE.LANDING;

CREATE TASK CTL.T_FILE_ARRIVAL
  TARGET_COMPLETION_INTERVAL = '5 MINUTES'
  WHEN SYSTEM$STREAM_HAS_DATA('BRONZE.LANDING_FILES_STREAM')
AS CALL CTL.SP_ON_FILES_ARRIVED();

-- SP_ON_FILES_ARRIVED (sketch)
INSERT INTO CTL.FILE_REGISTRY (FILE_ID, FEED_TYPE, FILE_PATH, FILE_NAME, FEED_DATE, FILE_SIZE, CHECKSUM, STATUS, REGISTERED_AT)
SELECT UUID_STRING(),
       IFF(STARTSWITH(RELATIVE_PATH, 'members/'), 'MEMBER', 'REDEMPTION'),
       RELATIVE_PATH, SPLIT_PART(RELATIVE_PATH, '/', -1),
       TO_DATE(REGEXP_SUBSTR(RELATIVE_PATH, 'feed_date=(\\d{8})', 1, 1, 'e'), 'YYYYMMDD'),
       SIZE, COALESCE(MD5, ETAG),
       IFF(ENDSWITH(RELATIVE_PATH, '/_SUCCESS'), 'MARKER', 'ARRIVED'), CURRENT_TIMESTAMP()
FROM BRONZE.LANDING_FILES_STREAM
WHERE METADATA$ACTION = 'INSERT';             -- consuming the stream in DML advances its offset

-- a feed_date is complete when both feeds have a MARKER (or the configured count + quiet period)
INSERT INTO CTL.RUN_REQUEST (REQUEST_ID, MODE, FROM_FEED_DATE, TO_FEED_DATE, STATUS, REQUESTED_BY, REQUESTED_AT)
SELECT UUID_STRING(), 'INCREMENTAL', FEED_DATE, FEED_DATE, 'QUEUED', 'EVENT:T_FILE_ARRIVAL', CURRENT_TIMESTAMP()
FROM CTL.FILE_REGISTRY
WHERE STATUS = 'MARKER'
GROUP BY FEED_DATE
HAVING COUNT(DISTINCT FEED_TYPE) = 2
   AND FEED_DATE > (SELECT MIN(LAST_FEED_DATE) FROM CTL.FEED_WATERMARK)
   AND FEED_DATE NOT IN (SELECT FROM_FEED_DATE FROM CTL.RUN_REQUEST WHERE STATUS IN ('QUEUED', 'PICKED'));
EXECUTE TASK T_ROOT_DAILY;                    -- only if a request was queued and the root is not running

-- T_ROOT_DAILY keeps a CRON schedule, now at the cut-off, as the safety net
ALTER TASK T_ROOT_DAILY SET SCHEDULE = 'USING CRON 0 3 * * * UTC';   -- = FILES_CUTOFF_TIME
```

Locally there are no events: `skypoints run` is started by hand, and `skypoints watch data/landing/` (optional) polls the folder for `_SUCCESS` markers to show the same behaviour.

#### 3.9 Silver SCD2 MERGE and Gold publish (ADR-013)

Silver stores each member version **once**, in `SILVER.MEMBER_HISTORY`. Before that, each run **stages** its member rows: the cleansing view types and standardises Bronze, derives `Age` and `Stale_Member` and sets the DQ flags, and `SP_STAGE_MEMBERS` writes the result to the transient table `SILVER.STG_MEMBER` (emptied and refilled every run). The DQ gate and the SCD2 MERGE both read the staging table; dedup and latest-record-wins are CTEs inside the MERGE. Everything else on the member side is a view over the history or a Gold table loaded from it.

```sql
-- 1. Cleansing view: Bronze → typed, standardised, derived, flagged (no storage)
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CLEANSED AS
SELECT r.RUN_ID, r.SOURCE_FILE, r.SOURCE_LINE_NO, r.FEED_DATE, r.REPLAY_OF_REJECT_ID,
       NULLIF(TRIM(r.MEMBER_ID), '')                              AS MEMBER_ID,
       INITCAP(TRIM(r.MEMBER_NAME))                               AS MEMBER_NAME,
       TRY_TO_DATE(r.ENROLLMENT_DATE, 'YYYYMMDD')                 AS ENROLLMENT_DATE,
       TRY_TO_DATE(r.LAST_FLIGHT_DATE, 'YYYYMMDD')                AS LAST_FLIGHT_DATE,
       UPPER(TRIM(r.TIER_CODE)) AS TIER_CODE, TRIM(r.AGENT_NAME) AS AGENT_NAME,
       UPPER(TRIM(r.STATE)) AS STATE, UPPER(TRIM(r.COUNTRY)) AS COUNTRY_RAW,
       c.COUNTRY_CODE, TRIM(r.POST_CODE) AS POST_CODE,
       TRY_TO_DATE(r.DOB, 'MMDDYYYY')                             AS DOB,
       UPPER(TRIM(r.IS_ACTIVE))                                   AS IS_ACTIVE,
       DATEDIFF(year, DOB, r.FEED_DATE)
         - IFF(TO_CHAR(DOB, 'MMDD') > TO_CHAR(r.FEED_DATE, 'MMDD'), 1, 0)      AS AGE,           -- FR-4
       DATEDIFF(day, LAST_FLIGHT_DATE, r.FEED_DATE)               AS DAYS_SINCE_LAST_FLIGHT,
       IFF(DAYS_SINCE_LAST_FLIGHT > 90, 'Y', 'N')                 AS STALE_MEMBER,                 -- FR-5
       SHA2(CONCAT_WS('|', MEMBER_NAME, ENROLLMENT_DATE, LAST_FLIGHT_DATE, TIER_CODE, AGENT_NAME,
                      STATE, c.COUNTRY_CODE, POST_CODE, DOB, IS_ACTIVE))      AS RECORD_HASH,
       -- RECORD_HASH leaves out AGE / STALE_MEMBER: a derived value changing with time never creates a version
       COALESCE(NOT c.IS_ENABLED, FALSE)                          AS IS_HELD,                      -- FR-16
       OBJECT_CONSTRUCT_KEEP_NULL(r.*)                            AS RAW_ROW,   -- the Bronze row as received, for rejects and replay
       /* DQ_REJECT_REASON and DQ_WARNINGS are generated from config/dq_rules.yaml (§7.2), never hand-written:
          DQ_REJECT_REASON = first failing REJECT rule id, NULL when the row is clean */
       ...                                                         AS DQ_REJECT_REASON,
       ...                                                         AS DQ_WARNINGS
FROM BRONZE.MEMBER_PROFILE_RAW r
LEFT JOIN CTL.COUNTRY_CONTROL c ON ARRAY_CONTAINS(UPPER(TRIM(r.COUNTRY))::VARIANT, c.ALIASES)
WHERE r.RECORD_TYPE = 'D';
-- Always queried with FEED_DATE BETWEEN :from AND :to (and the run's files), so Bronze is pruned (§3.6).
-- SILVER.V_REDEMPTION_FLAT does the same for redemptions with LATERAL FLATTEN (FR-8).

-- 1b. Staging load (T_STAGE_MEMBERS → SP_STAGE_MEMBERS): the run's rows, typed and derived, written once
INSERT OVERWRITE INTO SILVER.STG_MEMBER
SELECT :run_id, v.*, CURRENT_TIMESTAMP()          -- column order as in the DDL (§5.2)
FROM SILVER.V_MEMBER_CLEANSED v
WHERE v.FEED_DATE BETWEEN :from_date AND :to_date
  AND (:country IS NULL OR v.COUNTRY_CODE = :country);
-- INSERT OVERWRITE empties and loads in one transaction: a re-run or RETRY LAST rebuilds it.

-- 2. DQ gate (T_DQ_GATE): rejects to SILVER.REJECTS, counts to CTL.DQ_RESULTS, thresholds checked
INSERT INTO SILVER.REJECTS (RUN_ID, FEED_TYPE, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, COUNTRY_CODE,
                            RECORD_KEY, RAW_RECORD, REASON_CODE, SEVERITY)
SELECT :run_id, 'MEMBER', v.SOURCE_FILE, v.SOURCE_LINE_NO, v.FEED_DATE, v.COUNTRY_CODE, v.MEMBER_ID,
       v.RAW_ROW, v.DQ_REJECT_REASON, 'REJECT'          -- + REJECT_CLASS and EXPIRES_ON from CTL.DQ_RULE (§3.10)
FROM SILVER.STG_MEMBER v                               -- the run's staged rows
WHERE v.DQ_REJECT_REASON IS NOT NULL
  AND v.REPLAY_OF_REJECT_ID IS NULL;
-- A replayed reject that fails again updates its original REJECTS row (RETRY_COUNT + 1) instead of adding one.
-- above MAX_REJECT_PCT → the task returns 'BLOCK': the Silver and Gold tasks are skipped, the run fails (§3.7)

-- 3. SCD2 MERGE (T_MERGE_SILVER_MEMBERS): one statement, the "union" pattern
MERGE INTO SILVER.MEMBER_HISTORY t
USING (
  WITH clean AS (
    SELECT * FROM SILVER.STG_MEMBER                   -- staged once for this run (step 1b)
    WHERE DQ_REJECT_REASON IS NULL AND NOT IS_HELD
  ),
  per_day AS (                         -- dedup: latest record per member and feed_date (DQ-6 in the source)
    SELECT * FROM clean
    QUALIFY ROW_NUMBER() OVER (PARTITION BY MEMBER_ID, FEED_DATE
                               ORDER BY LAST_FLIGHT_DATE DESC NULLS LAST, SOURCE_LINE_NO DESC) = 1
  ),
  with_cur AS (                        -- add the current Silver version as the starting point
    SELECT p.*, h.RECORD_HASH AS CUR_HASH, h.LAST_FLIGHT_DATE AS CUR_LFD, h.FEED_DATE AS CUR_FD
    FROM per_day p
    LEFT JOIN SILVER.MEMBER_HISTORY h ON h.MEMBER_ID = p.MEMBER_ID AND h.IS_CURRENT
  ),
  newer AS (                           -- latest record wins: keep only records newer than all before them
    SELECT *,
           MAX(ARRAY_CONSTRUCT(LAST_FLIGHT_DATE, FEED_DATE)) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)                   AS PREV_MAX,
           LAG(RECORD_HASH) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE)        AS PREV_HASH
    FROM with_cur
  ),
  versions AS (
    SELECT *,
           LEAD(FEED_DATE) OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE)        AS NEXT_FROM,
           ROW_NUMBER()    OVER (PARTITION BY MEMBER_ID ORDER BY FEED_DATE)        AS VERSION_SEQ
    FROM newer
    WHERE (CUR_FD IS NULL OR (LAST_FLIGHT_DATE, FEED_DATE) > (CUR_LFD, CUR_FD))       -- newer than current
      AND (PREV_MAX IS NULL OR ARRAY_CONSTRUCT(LAST_FLIGHT_DATE, FEED_DATE) > PREV_MAX) -- newer than earlier days
      AND RECORD_HASH IS DISTINCT FROM COALESCE(PREV_HASH, CUR_HASH)                  -- something changed
  )
  -- a) one row per changed member that HAS a current version: closes it (merge key = MEMBER_ID)
  SELECT MEMBER_ID AS MERGE_KEY, v.* FROM versions v WHERE VERSION_SEQ = 1 AND CUR_HASH IS NOT NULL
  UNION ALL
  -- b) every new version: inserted (merge key NULL never matches)
  SELECT NULL AS MERGE_KEY, v.* FROM versions v
) s
ON t.MEMBER_ID = s.MERGE_KEY AND t.IS_CURRENT
WHEN MATCHED THEN UPDATE SET
  t.VALID_TO = s.FEED_DATE, t.IS_CURRENT = FALSE, t.CLOSED_BY_RUN_ID = :run_id, t.UPDATED_AT = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (MEMBER_ID, MEMBER_NAME, ENROLLMENT_DATE, LAST_FLIGHT_DATE, TIER_CODE, AGENT_NAME,
       STATE, COUNTRY_CODE, POST_CODE, DOB, IS_ACTIVE, AGE, STALE_MEMBER, DAYS_SINCE_LAST_FLIGHT, DQ_WARNINGS,
       RECORD_HASH, VALID_FROM, VALID_TO, IS_CURRENT, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, LAST_RUN_ID, UPDATED_AT)
VALUES (s.MEMBER_ID, s.MEMBER_NAME, s.ENROLLMENT_DATE, s.LAST_FLIGHT_DATE, s.TIER_CODE, s.AGENT_NAME,
       s.STATE, s.COUNTRY_CODE, s.POST_CODE, s.DOB, s.IS_ACTIVE, s.AGE, s.STALE_MEMBER, s.DAYS_SINCE_LAST_FLIGHT,
       s.DQ_WARNINGS, s.RECORD_HASH, s.FEED_DATE, s.NEXT_FROM, s.NEXT_FROM IS NULL,
       s.SOURCE_FILE, s.SOURCE_LINE_NO, s.FEED_DATE, :run_id, CURRENT_TIMESTAMP());
-- (Comparisons written as tuples for readability; the SQL file spells them out column by column.)

-- 4. Current view: exactly one row per member (asserted by DQ-6 before Gold is published).
--    AGE and STALE_MEMBER are recomputed as of CTL.AS_OF (the latest member feed date published, never
--    backwards; FR-21), so the current state never shows a value that was only true on the day the version
--    arrived. MEMBER_HISTORY keeps the values as of each version's FEED_DATE (point in time).
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CURRENT AS
SELECT h.* EXCLUDE (VALID_TO, IS_CURRENT, CLOSED_BY_RUN_ID, AGE, STALE_MEMBER, DAYS_SINCE_LAST_FLIGHT),
       DATEDIFF(year, h.DOB, a.AS_OF_DATE)
         - IFF(TO_CHAR(h.DOB, 'MMDD') > TO_CHAR(a.AS_OF_DATE, 'MMDD'), 1, 0)          AS AGE,
       DATEDIFF(day, h.LAST_FLIGHT_DATE, a.AS_OF_DATE)                                AS DAYS_SINCE_LAST_FLIGHT,
       IFF(h.LAST_FLIGHT_DATE IS NULL OR DAYS_SINCE_LAST_FLIGHT > 90, 'Y', 'N')       AS STALE_MEMBER,
       a.AS_OF_DATE
FROM SILVER.MEMBER_HISTORY h CROSS JOIN CTL.AS_OF a          -- CTL.AS_OF holds one row
WHERE h.IS_CURRENT;

-- 5. Gold publish (T_PUBLISH_GOLD), per enabled country, only members changed by this run
--    a) upsert the members whose current version is in this country
MERGE INTO GOLD.TABLE_INDIA g
USING (SELECT * FROM SILVER.V_MEMBER_CURRENT WHERE LAST_RUN_ID = :run_id AND COUNTRY_CODE = 'IND') s
ON g.MEMBER_ID = s.MEMBER_ID
WHEN MATCHED THEN UPDATE SET ...                  -- all attributes, PREVIOUS_COUNTRY_CODE, FEED_DATE, LAST_RUN_ID
WHEN NOT MATCHED THEN INSERT ...;
--    b) movers: remove members whose new current version is in another country
DELETE FROM GOLD.TABLE_INDIA g
USING SILVER.V_MEMBER_CURRENT s
WHERE s.MEMBER_ID = g.MEMBER_ID AND s.LAST_RUN_ID = :run_id AND s.COUNTRY_CODE <> 'IND';
-- Both statements, for every country, run in one transaction, so a mover is never in two tables or none.
-- Unchanged members are not touched, so Gold Time Travel only pays for real changes.
--    c) still inside the transaction: DQ-6, DQ-36 and DQ-39 (§3.10); any failure → ROLLBACK, the run fails

-- 6. Gold views: the zero-storage alternative and the history
CREATE OR REPLACE VIEW GOLD.V_INDIA AS SELECT * FROM SILVER.V_MEMBER_CURRENT WHERE COUNTRY_CODE = 'IND';
CREATE OR REPLACE VIEW GOLD.V_MEMBER_HISTORY AS
SELECT MEMBER_ID, MEMBER_NAME, COUNTRY_CODE, TIER_CODE, IS_ACTIVE, STALE_MEMBER, VALID_FROM, VALID_TO, IS_CURRENT,
       LAG(COUNTRY_CODE) OVER (PARTITION BY MEMBER_ID ORDER BY VALID_FROM)                 AS PREVIOUS_COUNTRY_CODE,
       COUNTRY_CODE IS DISTINCT FROM PREVIOUS_COUNTRY_CODE AND PREVIOUS_COUNTRY_CODE IS NOT NULL AS IS_COUNTRY_MOVE
FROM SILVER.MEMBER_HISTORY;
CREATE OR REPLACE VIEW GOLD.VW_MEMBER_REDEMPTIONS AS
SELECT r.*, m.COUNTRY_CODE, m.TIER_CODE, h.COUNTRY_CODE AS COUNTRY_AT_TXN, (m.MEMBER_ID IS NULL) AS IS_ORPHAN
FROM SILVER.REDEMPTION r
LEFT JOIN SILVER.V_MEMBER_CURRENT m ON m.MEMBER_ID = r.MEMBER_ID
LEFT JOIN SILVER.MEMBER_HISTORY  h ON h.MEMBER_ID = r.MEMBER_ID
      AND r.TXN_DATE >= h.VALID_FROM AND (r.TXN_DATE < h.VALID_TO OR h.VALID_TO IS NULL);

-- 7. Ageing refresh (T_REFRESH_DERIVED, FR-21): only rows whose derived value flips are rewritten
UPDATE CTL.AS_OF SET AS_OF_DATE = GREATEST(AS_OF_DATE, :to_feed_date), UPDATED_BY_RUN_ID = :run_id;
UPDATE GOLD.TABLE_INDIA                                       -- loop over CTL.COUNTRY_CONTROL
SET    AGE = <age as of :as_of>, STALE_MEMBER = <stale as of :as_of>, UPDATED_AT = CURRENT_TIMESTAMP()
WHERE  AGE IS DISTINCT FROM <age as of :as_of>                  -- birthday today
    OR STALE_MEMBER IS DISTINCT FROM <stale as of :as_of>;      -- last flight just crossed 90 days
-- DQ-38: the same WHERE clause must now return 0 rows in every Gold table.
-- The expressions are the ones in V_MEMBER_CURRENT, rendered from one SQL macro, so the two never disagree.
```

**Why an ageing step.** Gold is published incrementally: only members with a new version are touched. `AGE` and `STALE_MEMBER` change with the calendar, not with the data, so without this step a member who last flew 80 days ago would stay `STALE_MEMBER = 'N'` until they happen to send a new record. The refresh rewrites only the members whose value flips that day (about 1/365 of members for birthdays, plus those crossing 90 days). Those rows are spread across the table, so many micro-partitions are rewritten; that is cheap for country tables sized by the member base (millions of rows, A-30). If a table ever reaches billions of rows, the documented alternative is to compute `AGE` and `STALE_MEMBER` in the Gold view at read time and stop storing them (ADR-014). `RECORD_HASH` excludes both columns, so ageing never adds a history version.

**Why the history lives in Silver and the tables in Gold.** The history is the one thing that cannot be rebuilt once the old files are gone, so it is stored once, in the layer with 7 days of Time Travel and Fail-safe. The country tables are what the requirement asks for and what consumers read; they hold only the current version and can be rebuilt from `SILVER.V_MEMBER_CURRENT` at any time (`SP_REBUILD_GOLD`: one `INSERT OVERWRITE ... SELECT` per country from the view). The Gold views give the same data with no storage; switching a consumer from a table to a view is a one-line change if storage ever matters more than read speed.

**Cost of the SCD2 MERGE.** A daily MERGE rewrites the micro-partitions that hold the closed versions, and Time Travel (7 days) plus Fail-safe (7 days) keep the replaced partitions. Clustering `MEMBER_HISTORY` by (`COUNTRY_CODE`, `FEED_DATE`) and touching only changed members keeps that to a small share of the table. The documented alternative is **insert-only** history (no `VALID_TO`/`IS_CURRENT` columns; versions ordered by a window in the views): no partition is ever rewritten, so Time Travel costs almost nothing, but every read of the current state pays for a window function. We start with the MERGE version because Gold and consumers read the current state every day (ADR-013).

**Locally (DuckDB)** the same SQL runs with small dialect changes (`QUALIFY`, `MERGE` and `EXCLUDE` are supported; `TRY_TO_DATE` becomes `TRY_STRPTIME`), so the tests cover the real logic.

#### 3.10 Data quality framework, run statistics and reject handling (ADR-014)

**Five levels of checks.** Every rule in §7 belongs to one level, which decides where it runs and what a failure does:

| Level | Question it answers | Examples | Runs in | On failure |
|---|---|---|---|---|
| File | Is this file structurally what we expect? | DQ-11..14, DQ-28, DQ-32 | `T_DQ_GATE`, before any row is judged | The whole file is rejected (`FAIL_FILE`) or skipped |
| Row | Is this record valid on its own? | DQ-1..5, DQ-9, DQ-10, DQ-15..21, DQ-23, DQ-33, DQ-34 | Cleansing views, as one `DQ_REJECT_REASON` / `DQ_WARNINGS` expression | Row to `SILVER.REJECTS` (REJECT) or loaded with a warning (WARN) |
| Set | Is the data consistent with itself? | DQ-6, DQ-7, DQ-8, DQ-22, DQ-31, DQ-38 | Gate (in-file), publish and refresh (tables) | WARN, or the run fails before consumers see it |
| Cross-feed and cross-layer | Do the feeds and the layers agree? | DQ-24, DQ-25, DQ-35, DQ-36, DQ-37 | Gate and publish | WARN, or the publish is rolled back |
| Run | Do the numbers add up and look normal? | DQ-26, DQ-29, DQ-30, DQ-39 | Gate, publish, finalizer | WARN in the summary, or the run fails |

Rules are defined **once**, as SQL predicates in `config/dq_rules.yaml` (§7.2), and rendered into the DuckDB and Snowflake SQL, so the local tests and production run the same checks. Every check is set-based SQL; nothing evaluates rows one by one in Python (NFR-1).

**Run statistics: do the numbers add up?** `CTL.STEP_LOG` already records what each step did. `CTL.TABLE_STATS` adds what each table **holds** after the run, one row per run × table × country (Silver `MEMBER_HISTORY`, `REDEMPTION`, `REJECTS` and every Gold table):

- `ROWS_BEFORE`, `ROWS_INSERTED`, `ROWS_UPDATED`, `ROWS_DELETED`, `ROWS_AFTER`, `FLOW_BALANCED`;
- `CURRENT_MEMBERS`, `STALE_PCT`, `NULL_PCT` (an object, e.g. `{"AGENT_NAME": 80.0, "DOB": 1.2}`) and `AS_OF_DATE`;
- `AVG_7D_ROWS_AFTER` and `DEVIATION_PCT`, which feed the trend line in the run summary and DQ-30.

**DQ-39, flow balance:** for every table, `ROWS_BEFORE + ROWS_INSERTED − ROWS_DELETED = ROWS_AFTER`. Reconciliation of the files (DQ-25: received = loaded + rejected + held) proves nothing was lost on the way **in**; flow balance proves nothing was lost or doubled on the way **into the tables**, which a file-level check cannot see (a MERGE that inserts a member twice, a delete that misses a mover).

Why this stays cheap at billions of rows a day:

- Insert, update and delete counts come from each DML result (`RESULT_SCAN(LAST_QUERY_ID())`): no extra scan.
- Row counts before and after come from metadata (`COUNT(*)` on a table, or `INFORMATION_SCHEMA.TABLES.ROW_COUNT`), answered without a warehouse scan.
- The profile (null %, stale %) is computed **only on the run's rows**, in the same pass as the DQ gate; for very large days the gate profiles a `SAMPLE (1)`. Full tables are never scanned for statistics.
- Only aggregates are stored: a few hundred rows a day, kept for `STATS_KEEP_DAYS` (400) so year-on-year trends are possible.

```sql
-- Inside the Gold publish transaction, per country table (T_PUBLISH_GOLD)
SET rows_before = (SELECT COUNT(*) FROM GOLD.TABLE_INDIA);           -- metadata, no scan
MERGE INTO GOLD.TABLE_INDIA ...;  -- then: SELECT "number of rows inserted", "number of rows updated" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
DELETE FROM GOLD.TABLE_INDIA ...; -- then: "number of rows deleted"
INSERT INTO CTL.TABLE_STATS (RUN_ID, TABLE_NAME, COUNTRY_CODE, ROWS_BEFORE, ROWS_INSERTED, ROWS_UPDATED,
                             ROWS_DELETED, ROWS_AFTER, FLOW_BALANCED, CAPTURED_AT)
SELECT :run_id, 'GOLD.TABLE_INDIA', 'IND', $rows_before, :ins, :upd, :del, n, n = $rows_before + :ins - :del, CURRENT_TIMESTAMP()
FROM (SELECT COUNT(*) AS n FROM GOLD.TABLE_INDIA);
-- DQ-39: any FLOW_BALANCED = FALSE → ROLLBACK
-- DQ-36: (SELECT COUNT(*) FROM GOLD.TABLE_INDIA) = (SELECT COUNT(*) FROM SILVER.V_MEMBER_CURRENT WHERE COUNTRY_CODE = 'IND')
--        cheap: V_MEMBER_CURRENT is pruned to one country by the clustering key
```

**Reject handling: who acts, when, and how.** At a 0.5% reject rate on a billion rows, `SILVER.REJECTS` grows by about 5 million rows a day, so nobody can review it row by row. The rule is: **people decide per rule and per cause; automation acts on every row.** Each REJECT rule in `CTL.DQ_RULE` has a **reject class**:

| Class | Typical rules | Who fixes it | What happens automatically |
|---|---|---|---|
| `AUTO_RETRY` | DQ-9 (country not mappable yet) | Nobody, or a one-line config change | Every run re-checks open `AUTO_RETRY` rejects against the current config (aliases, `REF.ISO_COUNTRY`); the ones that now pass are replayed. After `REJECT_RETRY_DAYS` (default 14) they expire and are sent to the source |
| `CONFIG_FIX` | DQ-12, DQ-13, DQ-32 (whole file), DQ-17 / DQ-33 if made REJECT, a DQ-29 breach caused by one rule | A data engineer or steward, once per cause | DQ-29 or `FAIL_FILE` stops the run first. After the fix (alias, format, reference data), `SP_REPROCESS_REJECTS(rule_id, from_date, to_date)` marks the affected rejects `RETRYING`; the next run replays them. A rejected file is reloaded with `SP_RUN_LOAD('RANGE', d, d, force_reload => TRUE)` |
| `SOURCE_FIX` | DQ-1..4, DQ-14, DQ-20, DQ-21 (REJECT part), DQ-34 | The Source System | `T_FINALIZE` writes one feedback file per feed and date to Blob `outbound/rejects/<feed>/feed_date=YYYYMMDD/` (raw record, line number, rule id, description) and marks those rows `SENT_TO_SOURCE`. A corrected record for the same key in a later file closes the reject as `SUPERSEDED` |

Lifecycle (`REPROCESS_STATUS`): `NEW` → `RETRYING` → `REPROCESSED`, or `NEW` → `SENT_TO_SOURCE` → `SUPERSEDED`, or → `EXPIRED` / `IGNORED`. Rules:

- **Replay goes through the normal path.** The raw record (`RAW_RECORD` is the Bronze row as received) is written back into Bronze under the current run, with `FEED_DATE` = the run's date and `ORIGINAL_FEED_DATE` and `REPLAY_OF_REJECT_ID` kept. It passes the same DQ gate and SCD2 MERGE. Latest record wins still orders by `LAST_FLIGHT_DATE`, so a replayed old record can never overwrite a newer one, and its version starts on the day the pipeline learned it (A-27). A replay that fails again updates its original reject (`RETRY_COUNT + 1`) instead of adding a new one.
- **Nobody edits data rows by hand.** `SP_IGNORE_REJECTS(rule_id | reject_ids, reason)` is the only way to close a reject without data; it records `CURRENT_USER()` and a mandatory reason.
- **A person only steps in for exceptions:** a rule firing for the first time (`CTL.DQ_RULE.FIRST_FIRED_RUN_ID`), a threshold breach, a config change to approve, or a reject open longer than `REJECT_SLA_DAYS` (default 7). These appear in the run summary (§3.7); a hard-limit breach is an immediate alert.
- **The steward works from aggregates**: `SILVER.V_REJECT_SUMMARY` groups open rejects by rule, class, country and feed date, with counts, oldest age and three sample keys. Nobody pages through raw rows.
- **Self-healing cases are not rejects at all.** Rows of a disabled country are `HELD` and replayed on re-enable (FR-16); a redemption that arrives before its member is loaded with `IS_ORPHAN = TRUE` and resolves through the join view as soon as the member arrives (DQ-24 tracks how many stay orphaned).
- **Retention.** Closed rejects, and any reject older than `REJECTS_KEEP_DAYS` (default 90), are unloaded by `T_FINALIZE` to Blob `archive/rejects/` as Parquet and deleted, so the table holds only the working set.

```sql
-- Steward's view: one row per rule × class × country × date, never raw rows
CREATE OR REPLACE VIEW SILVER.V_REJECT_SUMMARY AS
SELECT r.REASON_CODE, d.DESCRIPTION, r.REJECT_CLASS, r.FEED_TYPE, r.COUNTRY_CODE, r.FEED_DATE, r.REPROCESS_STATUS,
       COUNT(*) AS REJECTS, MIN(r.REJECTED_AT) AS OLDEST, ARRAY_SLICE(ARRAY_AGG(r.RECORD_KEY), 0, 3) AS SAMPLE_KEYS
FROM SILVER.REJECTS r JOIN CTL.DQ_RULE d ON d.RULE_ID = r.REASON_CODE
GROUP BY ALL;

-- Source feedback file (T_FINALIZE), one folder per feed and date
COPY INTO @BRONZE.OUTBOUND/rejects/members/feed_date=20240115/
FROM (SELECT SOURCE_FILE, SOURCE_LINE_NO, RAW_RECORD:RAW_LINE::STRING AS RAW_LINE, REASON_CODE, REASON_DETAIL
      FROM SILVER.REJECTS
      WHERE FEED_TYPE = 'MEMBER' AND FEED_DATE = '2024-01-15' AND REJECT_CLASS = 'SOURCE_FIX' AND REPROCESS_STATUS = 'NEW')
FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = '|' COMPRESSION = GZIP) HEADER = TRUE OVERWRITE = TRUE;
UPDATE SILVER.REJECTS SET REPROCESS_STATUS = 'SENT_TO_SOURCE', SENT_TO_SOURCE_AT = CURRENT_TIMESTAMP()
WHERE FEED_TYPE = 'MEMBER' AND FEED_DATE = '2024-01-15' AND REJECT_CLASS = 'SOURCE_FIX' AND REPROCESS_STATUS = 'NEW';

-- Archive and purge (T_FINALIZE)
COPY INTO @BRONZE.ARCHIVE/rejects/ FROM (SELECT * FROM SILVER.REJECTS WHERE <closed or older than REJECTS_KEEP_DAYS>)
  PARTITION BY ('feed_date=' || TO_CHAR(FEED_DATE, 'YYYYMMDD')) FILE_FORMAT = (TYPE = PARQUET);
DELETE FROM SILVER.REJECTS WHERE <same condition>;
```

`BRONZE.OUTBOUND` and `BRONZE.ARCHIVE` are stages on the same storage integration, pointing at `outbound/` and `archive/` in the landing container; the integration's service principal gets write access to those two paths only. Locally, the same files are written under `data/outbound/` and `data/archive/`.

## 4. Inputs

### 4.1 Member profile flat file

- Delimiter `|`. Each line **starts** with a delimiter (`|H|...`, `|D|...`), so the first split field is empty; ignore it.
- Record type in field 1: `H` = header (column names), `D` = detail. Any other type → reject the line (`DQ-11`).
- No trailer record in the spec (see Q-list). If a `T` trailer with a count is present, validate it (`DQ-12`).
- File name: `members_<YYYYMMDD>_<HHMMSSTT>.txt` (assumed; see QUESTIONS.md). `YYYYMMDD` is the **feed business date**; `HHMMSSTT` = hours, minutes, seconds, hundredths.

Header (from the spec, 10 fields): `Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active`

Column spec (from the interface specification; note the conflicts marked ⚠):

| Pos | Column | Len | Type | Mandatory | Key | Notes |
|---|---|---|---|---|---|---|
| 1 | Member Name | 255 | VARCHAR | Y | **Y** ⚠ | Spec says key column. We treat Member ID as business key (A-1). |
| 2 | Member ID | 18 | VARCHAR | Y | N ⚠ | Real identifier; keep as string (leading zeros). |
| 3 | Enrollment Date | 8 | DATE | Y | N | `YYYYMMDD` |
| 4 | Last Flight Date | 8 | DATE | N | N | `YYYYMMDD` |
| 5 | Tier Code | 5 | CHAR | N | N | Seen: `GLD`, `SLV`, `PLT` |
| 6 | Agent Name | 255 | CHAR ⚠ | N | N | Treat as VARCHAR (CHAR(255) wastes space/pads) |
| 7 | State | 5 | CHAR | N | N | Seen: `CA`, `TN`, `NCR`, `ONT`, `VIC` |
| 8 | Country | 5 | CHAR | N ⚠ | N | Not mandatory, yet it drives routing (A-6) |
| 9 | Post Code | 5 | INT ⚠ | N | N | **In spec, missing from header and sample rows** (A-4) |
| 10 | Date of Birth | 8 | DATE | N | N | `03051985` ⇒ `MMDDYYYY` assumed (A-3) |
| 11 | Active Member | 1 | CHAR | N | N | Header calls it `Is_Active`; staging calls it `FLAG`. Seen: `A` |

**Parsing rule:** map columns **by header name, not by position**, so a file with or without `Post_Code` both parse. Unknown extra columns are kept in Bronze (`RAW_LINE`) and ignored downstream. A missing mandatory column fails the whole file (`DQ-13`).

### 4.2 Redemption JSON feed

```json
{ "member_id": "223457", "feed_date": "20240115",
  "redemptions": [
    { "txn_id": "RX10091", "txn_date": "20240110", "partner": "AeroLink",  "miles_redeemed": 12000, "status": "COMPLETED" },
    { "txn_id": "RX10092", "txn_date": "20240113", "partner": "SkyPoints", "miles_redeemed": 5000,  "status": "PENDING" } ] }
```

- Support **NDJSON** (one member object per line, preferred at scale) **and** a JSON array of member objects. A single object file is the sample's degenerate case.
- `member_id` is a string; `miles_redeemed` an integer; dates `YYYYMMDD`.
- The same `txn_id` can reappear on later days with a new `status` (e.g. `PENDING` → `COMPLETED`); latest `feed_date` wins (A-10).

### 4.3 Excel samples (`data/sample/excel/AUS.xlsx`, `IND.xlsx`, `USA.xlsx`)

Not referenced in the interface specification. Treated as **extra per-country test fixtures** that exercise edge cases (A-12). They have different layouts:

| File | Columns | Issues |
|---|---|---|
| AUS | Unique ID, Member Name, Tier Type, Date of Birth, Date of Enrollment, Date of Flight | DOB = literal string `NULL`; Enrollment = `2021-13-13` (invalid month) |
| IND | ID, Name, DOB, TierCode, EnrollmentDate, Individual or Corporate, Flight Date | Extra column `Individual or Corporate` (I/C) not in spec |
| USA | ID, Name, TierCode, EnrollmentDate, FlightDate | Dates as integers `MMDDYYYY` with leading zero lost (`1052022` = 01/05/2022) |
| All | IDs are 1,2,3 per file (local row numbers, not member IDs); no Country column (country implied by file name) | `Mike` appears in AUS (flight 2022-08-01) and USA (flight 2021-12-30) → moved-country test case |

The build should include a small **adapter** (`ingest/excel_adapter.py`) that maps these into the standard profile layout (country from filename), so they can be used as sample inputs. Excel is **not** a production input format.

## 5. Data model (target DDL — Snowflake reference)

Every table carries lineage columns: `RUN_ID` (one per pipeline run, from `CTL.PIPELINE_RUN`), `SOURCE_FILE`, `SOURCE_LINE_NO`, `FEED_DATE`, `LOADED_AT`. Schemas and their retention are in §3.5.

### 5.1 BRONZE (landing — never reject, store as received; transient, 1-day Time Travel)
```sql
CREATE TRANSIENT TABLE BRONZE.MEMBER_PROFILE_RAW (
  RUN_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  RECORD_TYPE STRING, RAW_LINE STRING,           -- the original line, for audit/replay
  MEMBER_NAME STRING, MEMBER_ID STRING, ENROLLMENT_DATE STRING, LAST_FLIGHT_DATE STRING,
  TIER_CODE STRING, AGENT_NAME STRING, STATE STRING, COUNTRY STRING, POST_CODE STRING,
  DOB STRING, IS_ACTIVE STRING,
  REPLAY_OF_REJECT_ID STRING, ORIGINAL_FEED_DATE DATE,   -- set only on a replayed reject (§3.10)
  LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;   -- no clustering key: load order already groups by FEED_DATE (§3.6)

CREATE TRANSIENT TABLE BRONZE.REDEMPTION_RAW (
  RUN_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  PAYLOAD VARIANT, REPLAY_OF_REJECT_ID STRING, ORIGINAL_FEED_DATE DATE,
  LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;
```
All-string Bronze is deliberate: a bad date must not fail the COPY of a billion-row file. Rows older than `RAW_KEEP_DAYS` are purged; the files in `processed/` are the archive.

### 5.2 SILVER (staged, cleansed, deduplicated, historised; permanent with 7-day Time Travel, staging transient)
```sql
-- Staging: the current run's member rows, typed and standardised, with Age and Stale_Member derived
-- and the DQ flags set. Transient, no Time Travel, emptied and refilled by every run (INSERT OVERWRITE);
-- read by the DQ gate and the SCD2 MERGE. Columns follow CTL.COLUMN_SPEC; the specification's sample
-- staging names are noted on the right (Q-19).
CREATE TRANSIENT TABLE SILVER.STG_MEMBER (
  STAGED_BY_RUN_ID STRING NOT NULL,                   -- run that refilled the table
  RUN_ID STRING,                                      -- run that loaded the Bronze row
  SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE, REPLAY_OF_REJECT_ID STRING,
  MEMBER_ID VARCHAR(18),                              -- Mem_Id
  MEMBER_NAME VARCHAR(255),                           -- Name
  ENROLLMENT_DATE DATE,                               -- Enroll_Dt
  LAST_FLIGHT_DATE DATE,                              -- Flight_Dt
  TIER_CODE VARCHAR(5),                               -- TIER
  AGENT_NAME VARCHAR(255), STATE VARCHAR(5),
  COUNTRY_RAW VARCHAR(50),                            -- as received
  COUNTRY_CODE CHAR(3),                               -- County (ISO alpha-3 after alias mapping)
  POST_CODE VARCHAR(10), DOB DATE,
  IS_ACTIVE CHAR(1),                                  -- FLAG
  AGE NUMBER(3),                                      -- derived, FR-4 (completed years at FEED_DATE)
  DAYS_SINCE_LAST_FLIGHT NUMBER,
  STALE_MEMBER CHAR(1),                               -- derived, FR-5 ('Y' when > 90 days since last flight)
  RECORD_HASH STRING, IS_HELD BOOLEAN, RAW_ROW VARIANT,
  DQ_REJECT_REASON STRING, DQ_WARNINGS ARRAY,
  STAGED_AT TIMESTAMP_NTZ
) DATA_RETENTION_TIME_IN_DAYS = 0;

-- The only permanent member table: one row per member version (SCD2)
CREATE TABLE SILVER.MEMBER_HISTORY (
  MEMBER_ID VARCHAR(18) NOT NULL, MEMBER_NAME VARCHAR(255) NOT NULL,
  ENROLLMENT_DATE DATE NOT NULL, LAST_FLIGHT_DATE DATE,
  TIER_CODE VARCHAR(5), AGENT_NAME VARCHAR(255), STATE VARCHAR(5),
  COUNTRY_CODE CHAR(3),                               -- standardised ISO-3166 alpha-3
  POST_CODE VARCHAR(10),                              -- string, not INT (A-5)
  DOB DATE, IS_ACTIVE CHAR(1),
  AGE NUMBER(3),                                      -- derived FR-4, as of the version's FEED_DATE
  STALE_MEMBER CHAR(1),                               -- derived FR-5 ('Y'/'N')
  DAYS_SINCE_LAST_FLIGHT NUMBER,                      -- helps explain STALE
  DQ_WARNINGS ARRAY,                                  -- non-blocking issues
  RECORD_HASH STRING,                                 -- change detection: a version is added only when it differs
  VALID_FROM DATE NOT NULL,                           -- FEED_DATE of the record that created the version
  VALID_TO DATE,                                      -- VALID_FROM of the next version; NULL while current
  IS_CURRENT BOOLEAN NOT NULL,                        -- exactly one TRUE per MEMBER_ID (DQ-6)
  SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  LAST_RUN_ID STRING,                                 -- run that inserted the version; Gold publish reads it
  CLOSED_BY_RUN_ID STRING,                            -- run that closed it
  UPDATED_AT TIMESTAMP_NTZ
) CLUSTER BY (COUNTRY_CODE, FEED_DATE);

-- Views (no storage): SILVER.V_MEMBER_CLEANSED, SILVER.V_REDEMPTION_FLAT (Bronze → typed, flagged; the member view feeds STG_MEMBER)
--                     SILVER.V_MEMBER_CURRENT (IS_CURRENT = TRUE)  — definitions in §3.9

CREATE TABLE SILVER.REDEMPTION (TXN_ID VARCHAR(50) PRIMARY KEY, MEMBER_ID VARCHAR(18),
  TXN_DATE DATE, PARTNER VARCHAR(100), MILES_REDEEMED NUMBER(12,0), STATUS VARCHAR(20),
  SOURCE_FILE STRING, FEED_DATE DATE, LAST_RUN_ID STRING, UPDATED_AT TIMESTAMP_NTZ) CLUSTER BY (TXN_DATE);

-- One quarantine table for both feeds
CREATE TABLE SILVER.REJECTS (
  REJECT_ID STRING DEFAULT UUID_STRING(), RUN_ID STRING, FEED_TYPE STRING,   -- MEMBER / REDEMPTION
  SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  COUNTRY_CODE CHAR(3),                     -- when it could be derived
  RECORD_KEY STRING,                        -- member_id or txn_id, if present
  RAW_RECORD VARIANT,                       -- the Bronze row as received (raw strings + RAW_LINE, or the JSON object): replayable
  REASON_CODE STRING,                       -- DQ rule id, see CTL.DQ_RULE
  REASON_DETAIL STRING, SEVERITY STRING,
  REJECT_CLASS STRING,                      -- AUTO_RETRY / CONFIG_FIX / SOURCE_FIX, from CTL.DQ_RULE (§3.10)
  REPROCESS_STATUS STRING DEFAULT 'NEW',    -- NEW / RETRYING / SENT_TO_SOURCE / REPROCESSED / SUPERSEDED / EXPIRED / IGNORED
  RETRY_COUNT NUMBER DEFAULT 0,
  EXPIRES_ON DATE,                          -- AUTO_RETRY only: REJECTED_AT + REJECT_RETRY_DAYS
  SENT_TO_SOURCE_AT TIMESTAMP_NTZ,
  CLOSED_BY_RUN_ID STRING, CLOSED_BY STRING, CLOSED_REASON STRING, CLOSED_AT TIMESTAMP_NTZ,  -- IGNORED needs CLOSED_BY + reason
  REJECTED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (REASON_CODE, FEED_DATE);
-- View SILVER.V_REJECT_SUMMARY (§3.10): open rejects by rule, class, country and date, with samples
```
Rejects are permanent tables because Bronze rows are purged after `RAW_KEEP_DAYS`: the quarantine is the only place a rejected record survives until it is replayed, superseded, expired or ignored. Closed rows and rows older than `REJECTS_KEEP_DAYS` are archived to Blob as Parquet and deleted (§3.10).

### 5.3 Control (CTL) and reference (REF)
```sql
-- Load control
CREATE TABLE CTL.RUN_REQUEST (REQUEST_ID STRING, MODE STRING, FROM_FEED_DATE DATE, TO_FEED_DATE DATE,
  COUNTRY_CODE CHAR(3), FORCE_RELOAD BOOLEAN, DRY_RUN BOOLEAN,
  STATUS STRING,                            -- QUEUED / PICKED / CANCELLED
  REQUESTED_BY STRING, REQUESTED_AT TIMESTAMP_NTZ, RUN_ID STRING);
CREATE TABLE CTL.FEED_WATERMARK (FEED_TYPE STRING PRIMARY KEY, LAST_FEED_DATE DATE,
  LAST_RUN_ID STRING, UPDATED_AT TIMESTAMP_NTZ);
CREATE TABLE CTL.PIPELINE_CONFIG (KEY STRING PRIMARY KEY, VALUE VARIANT, DESCRIPTION STRING,
  UPDATED_BY STRING, UPDATED_AT TIMESTAMP_NTZ);
  -- RAW_KEEP_DAYS=7, SNAPSHOT_KEEP_DAYS=7, AUTO_ENABLE_NEW_COUNTRY=TRUE, WH_SIZE_<MODE>, WH_SIZE_BASE,
  -- FILES_CUTOFF_TIME, RUN_SLA_TIME, EXPECTED_FILES_<FEED>, QUIET_MINUTES=15, VOLUME_DEVIATION_PCT=30, ALERT_REPEAT_HOURS=4,
  -- REJECT_RETRY_DAYS=14, REJECT_SLA_DAYS=7, REJECTS_KEEP_DAYS=90, STATS_KEEP_DAYS=400, PROFILE_SAMPLE_ROWS=100000000,
  -- DOB_FORMAT_FAIL_PCT=0.1, MEMBER_ID_LENGTH=6
CREATE TABLE CTL.AS_OF (AS_OF_DATE DATE, UPDATED_BY_RUN_ID STRING, UPDATED_AT TIMESTAMP_NTZ);
  -- one row: the date Age and Stale_Member are computed against; moves forward only (FR-21)

-- Run audit
CREATE TABLE CTL.PIPELINE_RUN (RUN_ID STRING PRIMARY KEY, REQUEST_ID STRING,
  MODE STRING, FROM_FEED_DATE DATE, TO_FEED_DATE DATE, COUNTRY_FILTER CHAR(3), DRY_RUN BOOLEAN,
  STATUS STRING,                            -- RUNNING / SUCCEEDED / FAILED / ROLLED_BACK
  SUMMARY_STATUS STRING,                    -- OK / WARN / CRITICAL (drives ✅ ⚠ ❌ in the summary email)
  REQUESTED_BY STRING, TRIGGER_TYPE STRING, -- SCHEDULE / MANUAL / RETRY
  TASK_GRAPH_RUN_ID STRING, WAREHOUSE_SIZE STRING, SNAPSHOT_ID STRING,
  ROWS_RECEIVED NUMBER, ROWS_LOADED NUMBER, ROWS_REJECTED NUMBER, ROWS_HELD NUMBER, CREDITS_USED NUMBER(10,3),
  STARTED_AT TIMESTAMP_NTZ, ENDED_AT TIMESTAMP_NTZ, ERROR_MESSAGE STRING);
CREATE TABLE CTL.STEP_LOG (RUN_ID STRING, STEP_NAME STRING, FEED_TYPE STRING, FEED_DATE DATE,
  COUNTRY_CODE CHAR(3), STATUS STRING,      -- SUCCEEDED / FAILED / SKIPPED / DRY_RUN
  ROWS_READ NUMBER, ROWS_INSERTED NUMBER, ROWS_UPDATED NUMBER, ROWS_DELETED NUMBER,
  ROWS_REJECTED NUMBER, ROWS_HELD NUMBER, DETAILS VARIANT,   -- dry-run preview, moves, partitions scanned
  QUERY_ID STRING, STARTED_AT TIMESTAMP_NTZ, ENDED_AT TIMESTAMP_NTZ, ERROR_MESSAGE STRING);

-- File manifest (replaces AUDIT.LOAD_LOG)
CREATE TABLE CTL.FILE_REGISTRY (FILE_ID STRING PRIMARY KEY, FEED_TYPE STRING, FILE_PATH STRING,
  FILE_NAME STRING, FEED_DATE DATE, FILE_TS STRING,          -- HHMMSSTT from the name
  FILE_SIZE NUMBER, CHECKSUM STRING,                         -- MD5 from the stage directory (ETAG if MD5 absent)
  EXPECTED_ROWS NUMBER,                                      -- from the H header / trailer / manifest (Q-21)
  ROWS_RECEIVED NUMBER, ROWS_LOADED NUMBER, ROWS_REJECTED NUMBER,
  STATUS STRING,  -- ARRIVED / MARKER (_SUCCESS) / REGISTERED / VALIDATED / LOADED / DUPLICATE / SUPERSEDED / FAILED
  RUN_ID STRING, LAST_SEEN_RUN_ID STRING, REGISTERED_AT TIMESTAMP_NTZ, LOADED_AT TIMESTAMP_NTZ);

-- Data quality: seeded from config/dq_rules.yaml and config/member_layout.yaml (§7.2), never edited by hand
CREATE TABLE CTL.COLUMN_SPEC (FEED_TYPE STRING, COLUMN_NAME STRING, HEADER_NAME STRING, SPEC_POSITION NUMBER,
  DATA_TYPE STRING, MAX_LENGTH NUMBER, IS_MANDATORY BOOLEAN,
  FORMAT STRING,                            -- 'YYYYMMDD', 'MMDDYYYY', ...
  IS_SPEC_KEY BOOLEAN, IS_BUSINESS_KEY BOOLEAN);   -- spec key = Member Name (DQ-31); business key = Member ID (A-1)
CREATE TABLE CTL.DQ_RULE (RULE_ID STRING PRIMARY KEY, DESCRIPTION STRING, FEED_TYPE STRING,
  CHECK_LEVEL STRING,                       -- FILE / ROW / SET / CROSS / RUN (§3.10)
  STAGE STRING,                             -- GATE / PUBLISH / REFRESH / FINALIZE
  SEVERITY STRING,                          -- REJECT / WARN / FAIL_FILE / FAIL_RUN / SKIP
  REJECT_CLASS STRING,                      -- AUTO_RETRY / CONFIG_FIX / SOURCE_FIX (REJECT rules)
  PREDICATE_SQL STRING,                     -- the failing condition, as rendered into the SQL
  FIRST_FIRED_RUN_ID STRING,                -- set the first time the rule fails: "new rule fired" in the summary
  IS_ACTIVE BOOLEAN);
CREATE TABLE CTL.DQ_RESULTS (RUN_ID STRING, RULE_ID STRING, FEED_TYPE STRING, COUNTRY_CODE CHAR(3),
  SEVERITY STRING, FAILED_ROWS NUMBER, CHECKED_ROWS NUMBER, RUN_AT TIMESTAMP_NTZ);
CREATE TABLE CTL.DQ_THRESHOLD (FEED_TYPE STRING, COUNTRY_CODE CHAR(3), RULE_ID STRING,  -- NULL = all
  SOFT_REJECT_PCT NUMBER(5,2),              -- above → warning in the summary
  MAX_REJECT_PCT NUMBER(5,2),               -- above → ACTION
  MIN_ROWS NUMBER, ACTION STRING);          -- FAIL_RUN / WARN
  -- seed: ('MEMBER', NULL, NULL, 0.5, 1.0, 1000, 'FAIL_RUN'), ('REDEMPTION', NULL, NULL, 0.5, 1.0, 1000, 'FAIL_RUN')
CREATE TABLE CTL.TABLE_STATS (RUN_ID STRING, FEED_DATE DATE, AS_OF_DATE DATE,
  TABLE_NAME STRING, COUNTRY_CODE CHAR(3),
  ROWS_BEFORE NUMBER, ROWS_INSERTED NUMBER, ROWS_UPDATED NUMBER, ROWS_DELETED NUMBER, ROWS_AFTER NUMBER,
  FLOW_BALANCED BOOLEAN,                    -- DQ-39
  CURRENT_MEMBERS NUMBER, STALE_PCT NUMBER(5,2),
  NULL_PCT OBJECT,                          -- per column, on the run's rows only
  AVG_7D_ROWS_AFTER NUMBER, DEVIATION_PCT NUMBER(6,2),
  CAPTURED_AT TIMESTAMP_NTZ);               -- aggregates only: a few hundred rows a day

-- Countries (replaces REF.COUNTRY)
CREATE TABLE CTL.COUNTRY_CONTROL (
  COUNTRY_CODE CHAR(3) PRIMARY KEY,         -- ISO alpha-3: IND, USA, PHL, CAN, AUS
  COUNTRY_NAME STRING, TARGET_TABLE STRING, -- TABLE_INDIA, ...
  ALIASES ARRAY,                            -- ['IN','IND','INDIA'], ['PHIL','PH','PHL'], ['AU','AUS']
  IS_ENABLED BOOLEAN DEFAULT TRUE,          -- the on/off switch
  DISABLED_FROM DATE, DISABLED_UNTIL DATE, DISABLED_REASON STRING,
  AUTO_CREATED BOOLEAN, CREATED_BY_RUN_ID STRING, CREATED_AT TIMESTAMP_NTZ,
  LAST_LOADED_FEED_DATE DATE, LAST_ROW_COUNT NUMBER,
  UPDATED_BY STRING, UPDATED_AT TIMESTAMP_NTZ);

-- Snapshots and notifications
CREATE TABLE CTL.SNAPSHOT_REGISTRY (SNAPSHOT_ID STRING, RUN_ID STRING, SOURCE_TABLE STRING,
  SNAPSHOT_TABLE STRING, CREATED_AT TIMESTAMP_NTZ, EXPIRES_AT TIMESTAMP_NTZ, STATUS STRING);  -- ACTIVE / RESTORED / DROPPED
CREATE TABLE CTL.NOTIFICATION_CONFIG (EVENT STRING, SEVERITY STRING, CHANNEL STRING,
  RECIPIENTS ARRAY, IS_ENABLED BOOLEAN);    -- RUN_SUMMARY, RUN_FAILED, FILES_MISSING, RUN_OVERDUE, COST_SPIKE
CREATE TABLE CTL.ALERT_LOG (ALERT_ID STRING, EVENT STRING, ALERT_KEY STRING, SEVERITY STRING,
  RUN_ID STRING, MESSAGE STRING, STATUS STRING,   -- OPEN / RESOLVED
  FIRST_SENT_AT TIMESTAMP_NTZ, LAST_SENT_AT TIMESTAMP_NTZ, SEND_COUNT NUMBER, RESOLVED_AT TIMESTAMP_NTZ);

-- Reference seed data
CREATE TABLE REF.ISO_COUNTRY (ALPHA3 CHAR(3) PRIMARY KEY, ALPHA2 CHAR(2), SHORT_NAME STRING);  -- full ISO-3166 list
CREATE TABLE REF.TIER (TIER_CODE STRING PRIMARY KEY, TIER_NAME STRING); -- GLD, SLV, PLT
CREATE TABLE REF.STATE_PROVINCE (COUNTRY_CODE CHAR(3), STATE_CODE STRING, STATE_NAME STRING, ALIASES ARRAY);  -- ISO-3166-2 (+ ONT, NCR), DQ-33
```

### 5.4 GOLD (consumer-facing; permanent, 11-day Time Travel)
```sql
-- Template; one table per CTL.COUNTRY_CONTROL row, created by SP_ONBOARD_COUNTRIES (never hand-written)
CREATE TABLE GOLD.TABLE_TEMPLATE (        -- exactly one row per MEMBER_ID across all country tables
  MEMBER_ID VARCHAR(18) PRIMARY KEY, MEMBER_NAME VARCHAR(255),
  ENROLLMENT_DATE DATE, LAST_FLIGHT_DATE DATE, TIER_CODE VARCHAR(5), AGENT_NAME VARCHAR(255),
  STATE VARCHAR(5), COUNTRY_CODE CHAR(3), POST_CODE VARCHAR(10), DOB DATE, IS_ACTIVE CHAR(1),
  AGE NUMBER(3), STALE_MEMBER CHAR(1),
  PREVIOUS_COUNTRY_CODE CHAR(3),          -- set when a member moves
  VALID_FROM DATE,                        -- since when this version is current (from Silver)
  RECORD_HASH STRING, SOURCE_FILE STRING, FEED_DATE DATE,
  LAST_RUN_ID STRING, UPDATED_AT TIMESTAMP_NTZ
);                                        -- no clustering key: one country per table; add CLUSTER BY (FEED_DATE) past ~1 TB
CREATE TABLE IF NOT EXISTS GOLD.TABLE_INDIA LIKE GOLD.TABLE_TEMPLATE;

-- Views (no storage), definitions in §3.9
--   GOLD.V_INDIA, GOLD.V_USA, ...   current members per country over SILVER.V_MEMBER_CURRENT
--   GOLD.V_MEMBER_HISTORY            every version, with PREVIOUS_COUNTRY_CODE and IS_COUNTRY_MOVE
--   GOLD.VW_MEMBER_REDEMPTIONS       redemptions + current member + COUNTRY_AT_TXN + IS_ORPHAN
```
Snowflake does not enforce PK/UNIQUE; uniqueness is guaranteed by the MERGE logic and checked by `DQ-6` (one current version per member in Silver, one row per member across Gold), and every publish is checked by DQ-36 and DQ-39. `AGE` and `STALE_MEMBER` are as of `CTL.AS_OF` and kept current by the ageing refresh (FR-21).

## 6. Functional requirements

### FR-1 Ingest member file to Bronze
- Parse by header names; store every line (H, D, others) with lineage. Never reject at this layer.
- Production: one batch `COPY INTO BRONZE.MEMBER_PROFILE_RAW FROM @BRONZE.LANDING/members/feed_date=YYYYMMDD/` per run, executed by task `T_LOAD_MEMBERS` (ADR-003, ADR-005). COPY INTO's own load history also skips files already loaded in the last 64 days.
- Register each file in `CTL.FILE_REGISTRY` first and skip a file whose checksum is already `LOADED` (idempotency, FR-14).
- **AC:** Given the 5-row sample file, When ingested, Then Bronze has 5 `D` rows + 1 `H` row, each with `SOURCE_LINE_NO`. Re-ingesting the same file adds 0 rows and logs `SKIPPED`.

### FR-2 Ingest JSON feed to Bronze
- One Bronze row per member object (VARIANT). Malformed JSON lines go to `SILVER.REJECTS` with `DQ-20`; the rest of the file still loads.
- **AC:** Given the sample JSON, Then Bronze has 1 row; Given an NDJSON file with 1 malformed line out of 3, Then 2 Bronze rows and 1 reject.

### FR-3 Standardise and type into the staging table
- Done by the view `SILVER.V_MEMBER_CLEANSED` over Bronze and written once per run to the staging table `SILVER.STG_MEMBER` (transient, emptied and refilled every run; §3.9, §5.2).
- Trim whitespace; empty string and literal `NULL`/`null` → SQL NULL.
- Dates: `YYYYMMDD` for Enrollment/Last Flight; DOB `MMDDYYYY`, left-padding to 8 digits if 7 (`3051985` → `03051985`, recorded as a DQ-10 `REPAIRED` warning). Each column's format comes from `CTL.COLUMN_SPEC`, not from code. Use `TRY_TO_DATE`; an unparsable date becomes NULL + a DQ outcome (see §7).
- Country: map `COUNTRY_RAW` (upper-cased) through `CTL.COUNTRY_CONTROL.ALIASES` → `COUNTRY_CODE` (`AU`→`AUS`, `PHIL`→`PHL`, `IND`→`IND`).
- Member ID: keep as string, trimmed. Do **not** cast to number.
- **AC:** `|D|Mateo|...|PHIL|...` → `COUNTRY_CODE='PHL'`; `|D|Jacob|...|AU|...` → `'AUS'`; DOB `03051985` → `1985-03-05`.

### FR-4 Derive Age
- `AGE = DATEDIFF(year, DOB, FEED_DATE)` minus 1 if the birthday hasn't occurred yet in that year (completed years). NULL if DOB is NULL.
- Reference date is the **feed business date**, not `CURRENT_DATE` (reproducible re-runs). Configurable `--as-of-date` for local runs.
- **AC:** DOB 1985-03-05, feed date 2024-03-04 → 38; feed date 2024-03-05 → 39. DOB NULL → AGE NULL.

### FR-5 Derive Stale_Member
- `DAYS_SINCE_LAST_FLIGHT = FEED_DATE - LAST_FLIGHT_DATE`. `STALE_MEMBER = 'Y'` if `> 90`, `'N'` if `<= 90`.
- Last Flight Date NULL → `STALE_MEMBER = 'Y'` (never flown counts as inactive; A-8) and a DQ warning.
- **AC:** 90 days → `N`; 91 days → `Y`; sample row with flight 2012-10-13 → `Y`.
- **AC (staging, FR-4 and FR-5):** Given the 5-row sample, When staged, Then `SILVER.STG_MEMBER` has 5 rows, each with `AGE` and `STALE_MEMBER` filled as of the feed date. Both values are carried into `SILVER.MEMBER_HISTORY` and kept current in `V_MEMBER_CURRENT` and Gold by FR-21.

### FR-6 Latest record wins → SILVER.MEMBER_HISTORY (SCD2)
- Candidate set = valid, not-held cleansed rows of the run's dates ∪ the member's current Silver version.
- Ordering per `MEMBER_ID` (A-2): `LAST_FLIGHT_DATE DESC NULLS LAST, FEED_DATE DESC, SOURCE_LINE_NO DESC`. In-file duplicates are resolved by the same ordering (`QUALIFY ROW_NUMBER() ... = 1`).
- One SCD2 `MERGE` (§3.9): a new version is added only if it is newer than the current version and every earlier candidate **and** its `RECORD_HASH` differs. The previous current version gets `VALID_TO` = the new `VALID_FROM` and `IS_CURRENT = FALSE`. A member has exactly one current version (DQ-6).
- `SILVER.V_MEMBER_CURRENT` shows the current version of every member.
- **AC:** Member 223457 in USA on day 1 and in IND (later flight date) on day 2 → `MEMBER_HISTORY` has 2 rows: USA with `VALID_TO = day 2`, `IS_CURRENT = FALSE`, and IND current; `V_MEMBER_CURRENT` has 1 row, `COUNTRY_CODE='IND'`. A day-3 file with an *older* flight date for the same member in CAN adds no version. The same record sent again adds no version. A 3-day `RANGE` with a change on each day adds 3 versions chained by `VALID_FROM`/`VALID_TO`.

### FR-7 Publish Gold country tables
- Country tables are listed in `CTL.COUNTRY_CONTROL` and created from `GOLD.TABLE_TEMPLATE` by `SP_ONBOARD_COUNTRIES` (locally: Python renders the DDL). Only **enabled** countries are published to (FR-16).
- Source = `SILVER.V_MEMBER_CURRENT` rows with `LAST_RUN_ID` = this run. Per country: `MERGE` the members now in that country; `DELETE` the members whose current country is another one. All countries in one transaction, after DQ-6 passed.
- Invariant: a member exists in **at most one** country table, and the country tables together equal `V_MEMBER_CURRENT` minus members with unknown country.
- **AC:** After the AC of FR-6, `TABLE_USA` has no 223457 and `TABLE_INDIA` has it with `PREVIOUS_COUNTRY_CODE='USA'`. `SELECT member_id FROM (UNION ALL of all country tables) GROUP BY 1 HAVING COUNT(*)>1` returns 0 rows. A run that changes no member of a country writes nothing to that country's table.
- Views ready alongside (ADR-002, ADR-013): `GOLD.V_<COUNTRY>` over `V_MEMBER_CURRENT` (same rows as the table, no storage) and `GOLD.V_MEMBER_HISTORY` (every version, with `IS_COUNTRY_MOVE`). Default for consumers = physical tables, because the business asked for tables.

### FR-8 Flatten redemptions
- Snowflake: `SELECT r.PAYLOAD:member_id::STRING, f.value:txn_id::STRING, ... FROM BRONZE.REDEMPTION_RAW r, LATERAL FLATTEN(input => r.PAYLOAD:redemptions) f`. DuckDB: `UNNEST`.
- Member object with empty/missing `redemptions` → 0 rows, not an error.
- `SILVER.REDEMPTION` MERGE on `TXN_ID`; latest `FEED_DATE` wins (status updates).
- **AC:** Sample JSON → 2 rows; RX10092 PENDING on day 1 and COMPLETED on day 2 → 1 row with `COMPLETED`.

### FR-9 Join redemptions to members
- `GOLD.VW_MEMBER_REDEMPTIONS`: `SILVER.REDEMPTION r LEFT JOIN SILVER.V_MEMBER_CURRENT m ON r.MEMBER_ID = m.MEMBER_ID`, exposing current country, tier, `IS_ORPHAN = (m.MEMBER_ID IS NULL)`, plus `COUNTRY_AT_TXN` from the `SILVER.MEMBER_HISTORY` version valid on `TXN_DATE` (§3.9, Q-4).
- Joins on Silver (one place per member), not on a country table, so a member who moved is attributed correctly with one join.
- **AC:** Redemption for 223457 dated before the move shows current country `IND` and `COUNTRY_AT_TXN = 'USA'`; a redemption for unknown member 999999 shows `IS_ORPHAN = TRUE`.

### FR-10 Run summary
- At the end of each run print and persist: rows received / loaded / rejected / held per feed, rejects by rule and class, new versions, members moved, rows per country table after the run and against the 7-day trend (`CTL.TABLE_STATS`), reject backlog.
- **AC:** received = loaded + rejected + held for every file (BO-3), and every table's flow balances (DQ-39).

### FR-11 CLI for local runs
- `skypoints run --members <file> --redemptions <file> --feed-date YYYYMMDD [--db path.duckdb]`
- `skypoints report` prints the run summary and per-country counts.
- `skypoints reset` drops the local DB (local runs only).

### FR-12 Load control (§3.2)
- `SP_RUN_LOAD(mode, from_date, to_date, country_code, force_reload, dry_run)` queues a `CTL.RUN_REQUEST` and starts the DAG. Modes `INCREMENTAL` (from `CTL.FEED_WATERMARK`), `RANGE`, `FULL` (rebuild Silver history and Gold into build tables + `SWAP`). `SP_RERUN(d)` = `SP_RUN_LOAD('RANGE', d, d)`.
- The watermark advances only after a successful, non-dry `INCREMENTAL` run, and never backwards.
- **AC:** Watermark 2024-01-14 and files for 01-15 and 01-16 → one INCREMENTAL run processes both dates and the watermark ends at 01-16. A `RANGE` 01-15..01-15 run twice gives identical Silver and Gold tables (no extra versions). A dry run writes `CTL.STEP_LOG` rows with status `DRY_RUN` and changes no Silver or Gold row, watermark or table list. A `RANGE` with `country_code => 'PHL'` publishes only PHL rows.

### FR-13 Run and step audit
- Every run has one `CTL.PIPELINE_RUN` row (mode, range, status, requested by, trigger, times, totals, warehouse size, snapshot) and one `CTL.STEP_LOG` row per step with rows read / inserted / updated / deleted / rejected / held and the `QUERY_ID`.
- **AC:** After a successful run, `ROWS_INSERTED` of the Silver member step equals the `MEMBER_HISTORY` rows with `LAST_RUN_ID = run`, and its `ROWS_UPDATED` equals the rows with `CLOSED_BY_RUN_ID = run`. A failed step leaves the run `FAILED` with `ERROR_MESSAGE` set, written by the finalizer.

### FR-14 File registry
- Every file is registered in `CTL.FILE_REGISTRY` before COPY, with checksum and the expected row count from the `H` header (or trailer/manifest, Q-21). Same checksum already `LOADED` → `DUPLICATE`, not loaded. Same name with a new checksum → held as a re-send with an alert, unless `RANGE` + `force_reload`.
- **AC:** Dropping the same file twice (also under a new name) loads it once and logs `DUPLICATE`. A header count of 5 with 4 `D` lines fails DQ-12.

### FR-15 Rejects and thresholds
- Every rejected row lands in `SILVER.REJECTS` with `REASON_CODE` = DQ rule id, its reject class and the Bronze row as received; the run continues. What happens next is FR-23. `CTL.DQ_THRESHOLD` sets a soft (warn) and a hard (fail) reject % per feed, optionally per country or rule.
- **AC:** 1 bad row in 1,000 with a 1% hard limit → run succeeds, 1 reject. 20 bad rows in 1,000 → DQ-29, the gate fails, nothing is written to Silver or Gold.

### FR-16 Country control, auto-onboarding and on/off (§3.4)
- `CTL.COUNTRY_CONTROL` lists every country table with its aliases and an `IS_ENABLED` switch. A new **valid ISO** country is registered and its table created automatically in the publish phase; a non-ISO code is rejected (DQ-9).
- `SP_SET_COUNTRY_ENABLED(code, flag, until_date, reason)`. Disabled ⇒ rows for that country are `HELD`: flagged in the cleansing view, kept in Bronze and skipped by the Silver MERGE; members leaving it are still removed from its table. Re-enabling queues a country-filtered `RANGE` that publishes the held rows.
- **AC:** A row with country `NZL` (not configured) → `TABLE_NEW_ZEALAND` exists, is in `CTL.COUNTRY_CONTROL` with `AUTO_CREATED = TRUE`, and holds the member. Country `XYZ` → reject DQ-9, no table. With `PHL` disabled, a PHL row is `HELD` and `TABLE_PHILIPPINES` is unchanged; after re-enable the member appears in it. Reconciliation includes held rows.

### FR-17 Retention, snapshots and rollback (§3.5)
- Schemas are created with the retention in §3.5. `FULL` and `RANGE` runs take zero-copy clones of `SILVER.MEMBER_HISTORY`, `SILVER.REDEMPTION` and every Gold table first, registered in `CTL.SNAPSHOT_REGISTRY` and dropped after `SNAPSHOT_KEEP_DAYS`. `SP_ROLLBACK_RUN(run_id)` swaps them back. Bronze rows older than `RAW_KEEP_DAYS` are purged.
- **AC (Snowflake, documented; DuckDB: file copy):** after a `FULL` run, `SP_ROLLBACK_RUN` restores the previous row counts and sets the run to `ROLLED_BACK`.

### FR-18 Notifications (§3.7)
- One run summary email per run (success, failure, dry run) with the sections in §3.7 and status ✅ / ⚠ / ❌. Immediate alerts only for: run failed or blocked, files missing at the cut-off, run overdue, cost spike. Alerts are deduplicated through `CTL.ALERT_LOG` and send a recovery notice.
- **AC:** A run with one soft-limit breach gets subject `⚠`; a failed gate gets `❌` and one immediate `RUN_FAILED` alert; the same missing-files condition checked four times in an hour sends one alert, and one recovery notice when files arrive. Locally `skypoints report` prints the same summary.

### FR-19 Event-driven start (§3.8)
- New files in `members/` and `redemptions/` reach Snowflake through Event Grid → Storage Queue → notification integration, which auto-refreshes the `@BRONZE.LANDING` directory table. A stream on it triggers `T_FILE_ARRIVAL`, which registers files and starts the DAG once both feeds of a `feed_date` have their `_SUCCESS` marker (or the configured file count and quiet period). The CRON run at the cut-off refreshes the directory itself and is the safety net.
- **AC (Snowflake, documented; locally `skypoints watch`):** members marker present, redemptions marker missing → no run; second marker lands → exactly one `INCREMENTAL` request for that date and one run. A duplicate event for the same file adds no request. With the event subscription disabled, the cut-off run still loads the complete day. Files moved to `processed/` start nothing.

### FR-20 Medallion layers and history (§3.9, ADR-013)
- Three layers: `BRONZE` (transient, as received), `SILVER` (transient `STG_MEMBER` staging, refilled every run; permanent `MEMBER_HISTORY`, `REDEMPTION`, `REJECTS`, plus views), `GOLD` (permanent: country tables and views). No separate member master.
- Every past version of a member stays queryable in `SILVER.MEMBER_HISTORY` / `GOLD.V_MEMBER_HISTORY`; Gold can be rebuilt from `SILVER.V_MEMBER_CURRENT`.
- `SILVER.STG_MEMBER` only ever holds the current run's rows.
- **AC:** After 3 daily runs, `GOLD.V_INDIA` and `GOLD.TABLE_INDIA` return the same rows. Truncating every Gold table and running the Gold publish for all members restores them exactly. `V_MEMBER_HISTORY` shows 223457 in USA then IND with `IS_COUNTRY_MOVE = TRUE` on the second version.

### FR-21 Derived columns stay current (§3.9 step 7)
- `AGE` and `STALE_MEMBER` in `SILVER.V_MEMBER_CURRENT` and in the Gold tables are as of `CTL.AS_OF` = the latest member feed date published (moves forward only). `SILVER.MEMBER_HISTORY` keeps them as of each version's `FEED_DATE`. `RECORD_HASH` excludes both, so a value changing with the calendar never creates a version.
- `T_REFRESH_DERIVED` rewrites only Gold rows whose value differs from the value as of `CTL.AS_OF`; DQ-38 asserts none is left.
- **AC:** A member who last flew on 2024-01-01 is loaded on 2024-03-01 (`N`) and sends no new record. The run for 2024-03-31 (90 days) leaves `N`; the run for 2024-04-01 (91 days) shows `Y` in `TABLE_x` and `V_x`, and `MEMBER_HISTORY` still has one version. DOB 1985-04-01: `AGE` 38 after the 2024-03-31 run, 39 after the 2024-04-01 run. `STEP_LOG.ROWS_UPDATED` of the refresh equals the number of members that flipped. A `RANGE` re-run of an older date does not move `CTL.AS_OF` backwards.

### FR-22 Table statistics and flow balance (§3.10)
- Every run writes one `CTL.TABLE_STATS` row per Silver and Gold table (per country for Gold): rows before, inserted, updated, deleted, after, flow balanced, current members, stale %, null % per column (run's rows only), 7-day average and deviation. Counts come from DML results and table metadata, never from a full scan.
- DQ-36 and DQ-39 run inside the Gold publish transaction; a failure rolls the publish back and fails the run.
- **AC:** After the sample run every country table has a `TABLE_STATS` row with `ROWS_BEFORE = 0` and `ROWS_INSERTED = ROWS_AFTER`; after the day-2 move, `TABLE_USA` shows `ROWS_DELETED = 1` and `TABLE_INDIA` `ROWS_INSERTED = 1`, both balanced. A test hook that inserts one member twice into a Gold table fails DQ-39, and the table is unchanged afterwards. `NULL_PCT:AGENT_NAME` is reported for the staging-style sample with 4 blank agents of 5.

### FR-23 Reject lifecycle and reprocessing (§3.10)
- Each REJECT rule has a class (`AUTO_RETRY`, `CONFIG_FIX`, `SOURCE_FIX`) in `CTL.DQ_RULE`. Status lifecycle `NEW` → `RETRYING` → `REPROCESSED`, `NEW` → `SENT_TO_SOURCE` → `SUPERSEDED`, or `EXPIRED` / `IGNORED`.
- Procedures: `SP_REPROCESS_REJECTS(rule_id, from_date, to_date, dry_run)`, `SP_IGNORE_REJECTS(rule_id | reject_ids, reason)` (reason mandatory, user recorded), feedback file and archive in `T_FINALIZE`. Replays are written back into Bronze under the current run and go through the normal DQ gate and SCD2 MERGE.
- **AC:** A row with country `PHIL` and no alias → DQ-9 reject, `AUTO_RETRY`; after `PHIL` is added to `PHL`'s aliases, the next run publishes it with no manual step and the reject is `REPROCESSED`. A row with no Member Name → `SOURCE_FIX`, written to `outbound/rejects/members/feed_date=…/`, status `SENT_TO_SOURCE`; a valid record for the same member in a later file closes it as `SUPERSEDED`. An `AUTO_RETRY` reject still failing after `REJECT_RETRY_DAYS` → `EXPIRED` and sent to the source. Replaying a record older than the member's current version adds no version. Replaying the same reject twice changes nothing. `SP_IGNORE_REJECTS` without a reason fails. Closed rejects older than `REJECTS_KEEP_DAYS` are in `archive/rejects/` and no longer in the table.

## 7. Data validations

Severity: **REJECT** = row excluded from Silver and Gold and written to `SILVER.REJECTS` with the rule id as reason code and the rule's reject class; **WARN** = row loaded, issue recorded in `DQ_WARNINGS` and `CTL.DQ_RESULTS`; **FAIL_FILE** = whole file rejected, run stops; **FAIL_RUN** = nothing (more) is published and the run fails; **SKIP** = the file is not loaded again. Level and class are explained in §3.10. Class: **A** = `AUTO_RETRY`, **C** = `CONFIG_FIX`, **S** = `SOURCE_FIX`.

| ID | Check | Level | Severity | Class | Triggered by sample? |
|---|---|---|---|---|---|
| DQ-1 | Member Name not null/blank | Row | REJECT | S | |
| DQ-2 | Member ID not null/blank | Row | REJECT | S | |
| DQ-3 | Enrollment Date not null and valid `YYYYMMDD` | Row | REJECT | S | AUS `2021-13-13` |
| DQ-4 | Every column within its specified length and type, generated from `CTL.COLUMN_SPEC` for **all 11 columns** (Name 255, ID 18, dates 8, Tier 5, Agent 255, State 5, Country 5, Post Code 10 (A-5), Is_Active 1). Mandatory columns → REJECT; optional columns → WARN and the value is set to NULL in Silver (kept in Bronze and in the reject file) | Row | REJECT / WARN | S | |
| DQ-5 | Member ID is digits only and length within expected range (configurable, default 6) | Row | WARN | | `22345`, `2256` |
| DQ-6 | Key uniqueness and history integrity: exactly one current version per `MEMBER_ID` in `SILVER.MEMBER_HISTORY`; each member's versions do not overlap and leave **no gaps** (each `VALID_TO` = the next version's `VALID_FROM`, `VALID_FROM < VALID_TO`); one row per member across Gold tables (asserted before and after the Gold publish) | Set | FAIL_RUN (Gold not published) | | |
| DQ-7 | Duplicate `MEMBER_ID` within the same file (resolved by latest-wins, but counted) | Set | WARN | | |
| DQ-8 | Same `MEMBER_ID` with different `MEMBER_NAME` across records | Set | WARN | | |
| DQ-9 | Country maps to a configured country via `CTL.COUNTRY_CONTROL` aliases, or is a valid ISO code (then auto-onboarded, DQ-27) | Row | REJECT | A | `PHIL`, `AU` map via alias; non-ISO codes rejected |
| DQ-10 | Optional dates (Last Flight, DOB) parse if present; a 7-digit DOB is padded and flagged `REPAIRED` | Row | WARN (set NULL) | | AUS DOB `NULL`; staging DOB `3051985` |
| DQ-11 | Record type ∈ {H, D, T} | File | REJECT line | S | |
| DQ-12 | Exactly one header, first line; record count in the `H` header / trailer / manifest (if present, Q-21) = `D` lines received, stored in `CTL.FILE_REGISTRY.EXPECTED_ROWS` | File | FAIL_FILE | C | |
| DQ-13 | Header contains all mandatory columns, by the names in `CTL.COLUMN_SPEC`; an optional spec column missing from the header (Post Code) is a warning; an unknown column name is kept in Bronze and reported | File | FAIL_FILE / WARN | C | Post Code absent from the header |
| DQ-14 | Field count of each D row = header field count | Row | REJECT | S | |
| DQ-15 | Date logic: DOB < Enrollment ≤ Last Flight ≤ Feed date; no future dates | Row | WARN | | |
| DQ-16 | Age plausible (0–120); member age ≥ minimum enrollment age (configurable) | Row | WARN | | |
| DQ-17 | Tier Code ∈ REF.TIER | Row | WARN | | |
| DQ-18 | Is_Active ∈ {A, I} (configurable) | Row | WARN | | |
| DQ-19 | Post Code: string, pattern per country if configured (not INT) | Row | WARN | | |
| DQ-20 | JSON line parses; `member_id`, `txn_id` present | Row | REJECT | S | |
| DQ-21 | `miles_redeemed` integer > 0; `status` ∈ {PENDING, COMPLETED, CANCELLED, FAILED} | Row | REJECT / WARN | S | |
| DQ-22 | `txn_id` unique within a feed | Set | WARN (latest wins) | | |
| DQ-23 | `txn_date` ≤ `feed_date` | Row | WARN | | |
| DQ-24 | Redemption `member_id` exists in `SILVER.V_MEMBER_CURRENT` (orphan check; resolves itself when the member arrives) | Cross | WARN | | |
| DQ-25 | Reconciliation: received = loaded + rejected + held per file | Run | FAIL_RUN | | |
| DQ-26 | Optional non-mandatory columns preserved: cleansed null-rate per column vs Bronze, and vs the 7-day `CTL.TABLE_STATS.NULL_PCT` (catches the Agent_Name loss seen in the staging sample) | Run | WARN | | Agent_Name blank in 4/5 staging rows |
| DQ-27 | New valid ISO country auto-onboarded (table created) | Run | WARN (in summary) | | |
| DQ-28 | File already loaded (same checksum) or re-sent with a new checksum | File | SKIP + WARN / alert | | |
| DQ-29 | Reject rate above the soft / hard limit in `CTL.DQ_THRESHOLD` | Run | WARN / FAIL_RUN | | |
| DQ-30 | Volume per feed or country deviates more than `VOLUME_DEVIATION_PCT` from the 7-day average (rows received and Gold rows after the run) | Run | WARN (in summary) | | |
| DQ-31 | Possible duplicate enrolment: the same normalised Member Name + DOB under more than one Member ID. The specification marks Member Name as the key column; this checks that key without routing on it (A-1) | Set | WARN | | |
| DQ-32 | DOB format profile per file: if more than `DOB_FORMAT_FAIL_PCT` of DOBs have a first pair above 12 (impossible as a month), the file is not `MMDDYYYY` and every age would be wrong; below the limit the rows get DQ-10 | File | FAIL_FILE | C | Guards A-3 (`03051985` is ambiguous) |
| DQ-33 | State is valid for the country (`REF.STATE_PROVINCE`, with aliases such as `ONT` → `ON`) | Row | WARN | | `ONT`, `NCR`, `VIC` checked against CAN, PHL, AUS |
| DQ-34 | JSON payload `feed_date` = the `feed_date` of the folder and file name | Row | REJECT | S | |
| DQ-35 | Redemption status does not regress: `COMPLETED`, `CANCELLED`, `FAILED` are final; a later `PENDING` for the same `txn_id` is recorded and not applied | Cross | WARN (update skipped) | | |
| DQ-36 | Per enabled country, the Gold table holds exactly the `V_MEMBER_CURRENT` rows of that country (count, and no member in the wrong table) | Cross | FAIL_RUN (publish rolled back) | | |
| DQ-37 | Redemption `txn_date` ≥ the member's `ENROLLMENT_DATE` | Cross | WARN | | |
| DQ-38 | Derived freshness: no Gold row whose `AGE` / `STALE_MEMBER` differs from the value as of `CTL.AS_OF`, and every Gold table's `TABLE_STATS.AS_OF_DATE` = the run's as-of date | Set | FAIL_RUN | | |
| DQ-39 | Flow balance per table: rows before + inserted − deleted = rows after (`SILVER.MEMBER_HISTORY`, `SILVER.REDEMPTION`, every Gold table) | Run | FAIL_RUN (publish rolled back) | | |

### 7.1 Issues visible in the sample data → rule → test

Each issue that the interface specification's sample shows has a rule and a test that proves the rule catches it.

| # | Issue in the sample | Handled by | Test |
|---|---|---|---|
| 1 | Key column is **Member Name**; Member ID is marked "not key" | A-1: Member ID is the business key (DQ-6, DQ-7, DQ-8); the spec's key is still checked by DQ-31 | `test_dq31_same_name_and_dob_under_two_ids_warns` |
| 2 | Header has 10 fields; the column table has 11 (Post Code) | Header-driven parsing by `CTL.COLUMN_SPEC` names; DQ-13 warns on the missing optional column | `test_dq13_header_without_post_code_parses_and_warns` |
| 3 | Member IDs `22345`, `2256` shorter than the others | DQ-5 | golden test: two DQ-5 warnings |
| 4 | Country `PHIL` (non-ISO) and `AU` (ISO-2) next to `USA`, `IND`, `CAN` | DQ-9 aliases → `PHL`, `AUS`; an unknown code is an `AUTO_RETRY` reject until an alias exists | `test_dq9_phil_maps_to_phl`, `test_fr23_auto_retry_after_alias_added` |
| 5 | DOB `03051985` (`MMDDYYYY`?) while other dates are `YYYYMMDD` | Per-column `FORMAT` in `CTL.COLUMN_SPEC` (A-3); DQ-32 fails a file that is clearly `DDMMYYYY` | `test_dq32_ddmm_file_fails`, `test_fr4_age_from_mmdd_dob` |
| 6 | Staging DOB `3051985`: leading zero lost (stored as a number) | Bronze keeps every value as a string; FR-3 pads, DQ-10 flags `REPAIRED` | `test_fr3_seven_digit_dob_padded_and_flagged` |
| 7 | Staging Agent_Name blank in 4 of 5 rows | DQ-26 null-rate Bronze vs Silver and vs the 7-day trend | `test_dq26_agent_name_loss_detected` |
| 8 | Staging renames: `County`, `FLAG`, `Enroll_Dt`, `TIER` | Staging columns follow `CTL.COLUMN_SPEC` names; the sample's `Mem_Id`, `County`, `FLAG` ... are mapped in the `SILVER.STG_MEMBER` DDL comments; DQ-13 reports unknown header names | `test_dq13_unknown_header_name_reported` |
| 9 | Post Code typed INT length 5 | Stored as string (A-5), DQ-19 pattern per country | `test_dq19_canadian_post_code_kept` |
| 10 | Agent Name `CHAR(255)`, Tier Code `CHAR(5)` holding 3 characters | Trim in the cleansing view; `VARCHAR` in the DDL; DQ-4 lengths from the spec | `test_fr3_trims_padded_char_values`, `test_dq4_lengths_from_column_spec` |
| 11 | State codes `ONT`, `NCR`, `VIC` (not all ISO-3166-2) | DQ-33 with aliases | `test_dq33_state_not_in_country_warns` |
| 12 | Every last flight in 2012 → every member stale | FR-5 as of the feed date; `STALE_PCT` per country in `CTL.TABLE_STATS` | golden test: all `STALE_MEMBER = 'Y'`, `STALE_PCT = 100` |
| 13 | Identical Enrollment, Flight, DOB and Agent on every row | Still checked by DQ-15; the profile in `CTL.TABLE_STATS` makes defaulted data visible | `test_fr22_profile_written` |
| 14 | Excel: DOB text `NULL`, Enrollment `2021-13-13`, dates as integers, same name with two IDs | FR-3 NULL handling, DQ-3, Excel adapter, DQ-31 (when DOBs match) | Excel fixture tests (§10) |
| 15 | JSON: `member_id` as a string, `feed_date` inside the payload, `PENDING` status, partner `SkyPoints` | DQ-20, DQ-34, DQ-35, G-21 | `test_dq34_payload_feed_date_mismatch_rejected`, `test_dq35_completed_not_reverted_to_pending` |

### 7.2 Rule catalogue: one definition, two engines

Rules are defined **once** in `config/dq_rules.yaml`: id, description, feed, level, stage, severity, reject class, and the failing condition as a **SQL predicate** over the cleansing view's columns. The column checks (DQ-1 to DQ-4) are generated from `config/member_layout.yaml`, which is the specification's column table (position, name, length, type, mandatory, format, key). `skypoints dq render` turns the catalogue into:

- the `DQ_REJECT_REASON` and `DQ_WARNINGS` expressions of the DuckDB and Snowflake cleansing views;
- the set and cross-layer assertions in `55_invariants.sql`, which run in the pipeline **and** in pytest (§10);
- the seed rows of `CTL.DQ_RULE` and `CTL.COLUMN_SPEC`.

Python never evaluates a rule row by row (NFR-1): it renders SQL, runs it, and records results. A new rule is one YAML entry plus one fixture row; no pipeline code changes.

```yaml
# config/dq_rules.yaml (excerpt)
- id: DQ-9
  description: Country maps to a configured country or a valid ISO code
  feed: MEMBER
  level: ROW
  stage: GATE
  severity: REJECT
  reject_class: AUTO_RETRY
  fails_when: "COUNTRY_RAW IS NULL OR (COUNTRY_CODE IS NULL AND NOT IS_VALID_ISO)"
- id: DQ-33
  description: State is valid for the country
  feed: MEMBER
  level: ROW
  stage: GATE
  severity: WARN
  fails_when: "STATE IS NOT NULL AND NOT EXISTS_IN('REF.STATE_PROVINCE', COUNTRY_CODE, STATE)"
```

## 8. Non-functional requirements

| ID | Requirement | How |
|---|---|---|
| NFR-1 Scale | Billions of rows/day | Daily batch `COPY INTO` (only the run's `feed_date` folders, `ON_ERROR = CONTINUE` into Bronze strings) from many compressed files (100–250 MB each) in parallel; set-based SQL only, no row-by-row Python in prod; partition-aware steps and `CLUSTER BY (COUNTRY_CODE, FEED_DATE)` on large tables; warehouse sized per mode (§3.6) |
| NFR-2 Incremental | Cost ∝ daily volume | Only the day's Bronze rows are read; the SCD2 MERGE adds versions only for changed members (`RECORD_HASH`) and Gold touches only those; no full rebuilds |
| NFR-3 Idempotent | Safe re-runs | File checksum in `CTL.FILE_REGISTRY`; SCD2 MERGE adds a version only for a newer, different record; Gold MERGE; per-run `RUN_ID`; deterministic `as_of` = feed date |
| NFR-4 Observability | Explain every number | `CTL.PIPELINE_RUN`, `STEP_LOG`, `FILE_REGISTRY`, `DQ_RESULTS`, `TABLE_STATS` (rows per table and flow balance, DQ-39), run summary email, structured logs (JSON) |
| NFR-5 Security | PII protected | Role-based access per country schema; masking policy on DOB/name for non-privileged roles (documented) |
| NFR-6 Quality | Production-grade code | Python 3.11+, type hints, `ruff` lint+format, `pytest` with ≥ 90% line coverage on `src/`, small pure functions, no hardcoded country names |
| NFR-7 Config | No code change for a new country | Valid ISO countries are onboarded automatically; aliases and the on/off switch live in `CTL.COUNTRY_CONTROL` (`config/countries.yaml` locally) |
| NFR-8 Local runtime | The sample run finishes in < 1 min on a laptop | DuckDB file DB; `make demo` |
| NFR-9 Perf test | Prove the scale story locally | `scripts/generate_data.py --rows 10_000_000` and a timed run reported in README |
| NFR-10 Cost | Storage and compute follow the data, not history | Retention per layer (§3.5), one stored copy of each member version, Bronze purge, expiring snapshots, warehouse back to base size after every run, Resource Monitor |
| NFR-11 Operability | An on-call engineer can see, re-run, pause and undo | `SP_RUN_LOAD` modes and dry run, country switch, `SP_ROLLBACK_RUN`, run summary email and immediate alerts (§3.2–§3.9) |

## 9. Repository structure (to be built)

```
skypoints-pipeline/
├── README.md  pyproject.toml  Makefile
├── docs/  BRD.md  PRD.md  QUESTIONS.md  DECISIONS.md  ARCHITECTURE.md  diagrams/
├── config/ countries.yaml  tiers.yaml  pipeline.yaml  member_layout.yaml (spec column table)  dq_rules.yaml (rule catalogue)
├── sql/
│   ├── snowflake/  00_schemas.sql 01_bronze.sql 02_silver.sql 03_ctl.sql 05_gold.sql 08_landing_events.sql
│   │               10_load_bronze.sql 20_silver_views.sql 25_stage_members.sql 30_dq.sql (rendered) 40_merge_silver.sql 50_publish_gold.sql
│   │               55_invariants.sql (rendered) 56_table_stats.sql 57_refresh_derived.sql 60_redemptions.sql 70_gold_views.sql
│   │               90_tasks.sql 91_run_load.sql 92_notifications.sql 95_retention.sql 96_rejects.sql
│   └── duckdb/     (same names, DuckDB dialect, executed by tests and local runs)
├── src/skypoints/
│   ├── cli.py  config.py  pipeline.py (orchestrates steps)
│   ├── ingest/ flat_file.py  json_feed.py  excel_adapter.py
│   ├── transform/ standardise.py  derive.py  scd2.py  publish_gold.py
│   ├── dq/ catalogue.py (loads YAML, renders SQL)  runner.py (runs rendered SQL, writes DQ_RESULTS)  rejects.py
│   ├── control/ runs.py  file_registry.py  countries.py  summary.py   (CTL tables, load modes, run summary)
│   └── db.py (thin engine wrapper: DuckDB now, Snowflake connector pluggable)
├── tests/
│   ├── unit/ (pure functions: date parsing, age, stale, country mapping, catalogue rendering)
│   ├── dq/ (rule matrix: one bad fixture row per rule; invariants)
│   ├── integration/ (end-to-end on DuckDB with fixtures)
│   └── fixtures/ members_sample.txt  redemptions_sample.json  day2_moves.txt  bad_members.txt  bad_redemptions.ndjson
│                 expected_dq.yaml (rule → fixture line → expected outcome) ...
├── data/sample/ (sample inputs incl. converted Excel samples)
└── scripts/ generate_data.py  convert_excel.py
```

## 10. Test plan (TDD)

- **Unit** (fast, no DB): date parsing incl. 7-digit DOB, age on/around birthday, stale at 90/91 days and NULL, country alias mapping, ID checks, catalogue rendering (each YAML rule renders to valid DuckDB and Snowflake SQL).
- **DQ rule matrix** (DuckDB): `bad_members.txt` and `bad_redemptions.ndjson` hold **one bad row per rule**, listed in `expected_dq.yaml`. One parametrised test per rule asserts that the rule fires **exactly once, on its own row**, with the right severity and reject class, and that it **never fires on the clean golden file** (no false positives). A rule without a fixture row fails the suite, so the catalogue and the tests cannot drift apart. File-level rules (DQ-12, DQ-13, DQ-32) have one fixture file each.
- **Invariants, written once** (`55_invariants.sql`): DQ-6, DQ-36, DQ-38, DQ-39 and "one country table per member" are SQL queries that must return 0 rows. pytest runs them after every integration scenario, and the pipeline runs the same files after every publish, so a test and a production check can never disagree.
- **Integration** (DuckDB in-memory): sample file → expected rows per country table; two-day move scenario (two Silver versions, one Gold row, mover changes table); re-run idempotency (no extra versions); JSON flatten + status update; orphan redemptions; reconciliation.
- **Golden test**: the exact sample in the interface specification → expected `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES`, `TABLE_CANADA`, `TABLE_AUSTRALIA` contents and DQ warnings (IDs `22345`, `2256`).
- **Excel fixtures**: AUS/IND/USA via adapter → `Mike` ends in AUS only (latest flight 2022-08-01); Jonnathan rejected (DQ-3); AUS Mike DOB NULL → AGE NULL.
- **Property-style**: random valid rows never land in more than one country table; a `RANGE` over any window gives the same current rows and the same history as processing the days one by one; at most one current version per member and no overlapping validity ranges.
- **SCD2 and Gold** (DuckDB): unchanged record adds no version; older record adds no version; three changes in one range give three chained versions; Gold equals `V_MEMBER_CURRENT` per country; Gold rebuilt from Silver equals Gold loaded incrementally; `COUNTRY_AT_TXN` picks the version valid on the transaction date.
- **Operability** (DuckDB): INCREMENTAL catch-up of two days and watermark; RANGE idempotency; dry run changes nothing; duplicate file skipped; reject threshold fails the gate; new ISO country onboarded, non-ISO rejected; disabled country held then replayed; run summary status ✅/⚠/❌ and alert dedupe.
- **Consistency and rejects** (DuckDB): ageing refresh flips Stale at 91 days and Age on the birthday with no new version (FR-21); `TABLE_STATS` rows and flow balance after every scenario, and a forced double insert rolled back (FR-22); reject lifecycle: auto-retry after an alias, source feedback file, superseded by a corrected record, expiry, ignore needs a reason, archive (FR-23).
- **Scale with injected faults**: `scripts/generate_data.py --rows 10_000_000 --fault-rate 0.5` injects bad rows per rule at known rates; the run's reject counts per rule must equal the injected counts exactly, and every flow balances.
- Test names reference requirement IDs. CI command: `make test` (ruff + pytest + coverage).

## 11. Milestones (= commit plan, small incremental commits)

1. Scaffold: pyproject, ruff, pytest, Makefile, empty CLI. *(commit)*
2. Reference config: countries + aliases, tiers; tests for mapping. *(commit)*
3. Flat-file parser to Bronze (header-driven, lineage, record types) — FR-1, DQ-11..14. *(commit per rule group)*
4. Silver cleansing view and the `SILVER.STG_MEMBER` staging load: standardisation + typing — FR-3, DQ-1..5, DQ-10. *(commits)*
5. Derived columns in staging — FR-4, FR-5. *(commit)*
6. Remaining DQ rules + rejects + DQ_RESULTS — §7. *(commits)*
7. Silver SCD2 MERGE (latest wins, versions) — FR-6, FR-20. *(commits)*
8. Gold country tables, publish and views — FR-7, DQ-6. *(commit)*
9. JSON ingest + flatten + redemption MERGE — FR-2, FR-8, DQ-20..24. *(commits)*
10. Join view + run summary + reconciliation — FR-9, FR-10, DQ-25. *(commit)*
11. Snowflake SQL mirrored from the DuckDB SQL. *(commit)*
12. CLI, Excel adapter, data generator, perf numbers, README polish. *(commits)*
13. Control tables, run/step audit and file registry — FR-13, FR-14, DQ-28. *(commits)*
14. `SILVER.REJECTS` + thresholds — FR-15, DQ-29. *(commit)*
15. Load modes, watermark and dry run — FR-12. *(commits)*
16. Country control: auto-onboarding and on/off — FR-16, DQ-27. *(commits)*
17. Run summary and alerts — FR-18, DQ-30. *(commit)*
18. Snowflake ops SQL: retention, snapshots, rollback, warehouse sizing, alerts — FR-17, §3.5–§3.7. *(commit)*
19. Event-driven start: notification integration, auto-refreshed stage, stream, `T_FILE_ARRIVAL`, completeness check — FR-19, §3.8. *(commit)*
20. Rule catalogue and column spec: YAML, renderer, `CTL.DQ_RULE` / `CTL.COLUMN_SPEC` seeds, rule matrix fixtures — §7, DQ-31..35. *(commits; in practice built with milestones 4 and 6)*
21. Table statistics, flow balance, Gold-vs-Silver check and invariants — FR-22, DQ-36, DQ-39. *(commit)*
22. Ageing refresh and `CTL.AS_OF` — FR-21, DQ-38. *(commit)*
23. Reject lifecycle: classes, replay, feedback file, ignore, archive, steward view — FR-23. *(commits)*

## 12. Assumptions, gray areas, open questions

Kept in one place: **[QUESTIONS.md](QUESTIONS.md)**. Short version of the assumptions the build relies on:

| ID | Assumption |
|---|---|
| A-1 | `MEMBER_ID` is the business key (spec's "key = Member Name" is treated as an error; names aren't unique, e.g. two `Mike`s). |
| A-2 | "Latest" = latest `LAST_FLIGHT_DATE`, tie-break `FEED_DATE`, then line number. |
| A-3 | DOB format is `MMDDYYYY` (US style, matches the US-centric sample); leading zero may be missing. |
| A-4 | Post Code is optional and may be absent from the file; parse by header name. |
| A-5 | Post Code stored as string (INT breaks leading zeros and non-numeric codes like Canada's). |
| A-6 | Country is required for routing even though not marked mandatory; missing/unknown → quarantine. |
| A-7 | Age and Stale are computed against the feed business date. |
| A-8 | NULL Last Flight Date → Stale = `Y`. |
| A-9 | `Is_Active` values: `A` = active, `I` = inactive. Inactive members still go to country tables (flag kept). |
| A-10 | Same `txn_id` later in time = status update; latest feed wins. |
| A-11 | Daily files are full-or-delta snapshots of changed members (pipeline works for both because of MERGE). |
| A-12 | The Excel files are extra test fixtures for country-specific sources, not production inputs. |
| A-13 | Country table name = `TABLE_<COUNTRY_NAME>` upper case (`TABLE_INDIA`), driven by `CTL.COUNTRY_CONTROL`. |
| A-20 | A country code that is a valid ISO-3166 code but not yet configured is a **new country** to onboard automatically; anything else is a data error. |
| A-21 | Snowflake **Enterprise** edition (Time Travel above 1 day). On Standard, Silver and Gold get 1 day and rollback relies on snapshots only. |
| A-22 | The source can add a record count to the `H` header (or a trailer / manifest file) so files can be reconciled; until it does, `EXPECTED_ROWS` is NULL and reconciliation uses received = loaded + rejected + held. |
| A-23 | Disabling a country holds its incoming rows (replayed on re-enable) rather than discarding them. |
| A-24 | Notification thresholds (cut-off time, SLA, credit quota, ±30% volume) are placeholders to agree with operations. |
| A-25 | The Source System writes a `_SUCCESS` marker per feed and `feed_date` **after** its last data file (optionally with file and record counts). Without it, completeness falls back to a configured file count plus a quiet period. |
| A-26 | The landing storage account, the Event Grid subscription, the Storage Queue and the Snowflake account are in the **same Azure region**; the `Microsoft.EventGrid` resource provider is registered and the team can grant *Storage Queue Data Contributor* to Snowflake's service principal. |
| A-27 | Member history is kept **as the pipeline learned it**: a version starts on the `FEED_DATE` that delivered it. A late file with older records does not rewrite the past; `FULL` rebuilds the history in business order when needed. Consumers need the current state daily and the history for analysis, not as-of-source-system time travel. |
| A-28 | A file whose DOBs are clearly not `MMDDYYYY` (more than `DOB_FORMAT_FAIL_PCT` with a first pair above 12) is stopped as a whole (DQ-32) rather than loaded with wrong ages. |
| A-29 | Rejects: auto-retry for 14 days, steward SLA 7 days, kept in Snowflake 90 days, then archived to Blob as Parquet. Table statistics are kept 400 days. |
| A-30 | Country tables are sized by the **member base** (millions of rows), not by the daily feed volume (billions of records), so the daily ageing refresh rewriting the members whose Age or Stale flips is cheap. |
| A-31 | The Source System can take a daily **reject feedback file** per feed and date (from `outbound/rejects/`) and resend corrected records in a later file. |
