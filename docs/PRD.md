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
- **Medallion layers (ADR-013):** `BRONZE` (as received, transient, Time Travel 1 day) → `SILVER` (cleansed and validated through views, then **one SCD2 member history table** with a current-row view, plus redemptions and rejects; permanent, Time Travel 7 days) → `GOLD` (per-country tables for consumers, plus zero-storage country views and a history view; permanent, Time Travel 11 days). There is **no persisted staging layer and no separate member master**: cleansing, casting, DQ and dedup run inside one MERGE from Bronze, so each member row is stored once in Silver and once in Gold. The `CTL` schema holds run control, audit, the file registry and country control (§5.3).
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
 [3] SILVER       views, no storage: SILVER.V_MEMBER_CLEANSED, SILVER.V_REDEMPTION_FLAT
                    (trim, NULLs, dates, country aliases, Age, Stale_Member, DQ flags, read straight from Bronze)
            │     DQ gate → SILVER.REJECTS (reason code = DQ rule id), CTL.DQ_RESULTS, CTL.DQ_THRESHOLD
            │     one SCD2 MERGE per run (CTEs: cleanse → dedup QUALIFY ROW_NUMBER → latest record wins → versions)
            ▼
                  SILVER.MEMBER_HISTORY  (SCD2: VALID_FROM, VALID_TO, IS_CURRENT; the only stored member table)
                  SILVER.V_MEMBER_CURRENT (view: IS_CURRENT = TRUE → exactly one row per member)
                  SILVER.REDEMPTION      (dedup by txn_id, latest status wins)
                  PERMANENT, Time Travel 7 days, zero-copy snapshot before FULL/RANGE
            ▼
 [4] GOLD         GOLD.TABLE_INDIA, GOLD.TABLE_USA, ...  (tables, registered in CTL.COUNTRY_CONTROL)
                    loaded from V_MEMBER_CURRENT; only changed members are touched, movers change table
                    new valid ISO country → table auto-created; disabled country → rows HELD
                  GOLD.V_INDIA, ... (zero-storage country views over V_MEMBER_CURRENT, the documented alternative)
                  GOLD.V_MEMBER_HISTORY (full timeline incl. country moves), GOLD.VW_MEMBER_REDEMPTIONS
                  PERMANENT, Time Travel 11 days

 Control (CTL)    RUN_REQUEST, FEED_WATERMARK, PIPELINE_RUN, STEP_LOG, FILE_REGISTRY, COUNTRY_CONTROL,
                  DQ_RESULTS, DQ_THRESHOLD, PIPELINE_CONFIG, SNAPSHOT_REGISTRY, NOTIFICATION_CONFIG, ALERT_LOG
```

Orchestration (production): **Snowflake Tasks** (ADR-005), one run per `feed_date`. Locally, the Python CLI runs the same steps in order.

#### 3.1 Snowflake Tasks DAG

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
3. Every child task calls one stored procedure (`CALL SP_MERGE_SILVER_MEMBERS(:run_id)`, ...), so the SQL lives in versioned files, not inside task definitions. Each procedure writes one `CTL.STEP_LOG` row per step (FR-13).
4. `T_DQ_GATE` reads the run's Bronze rows through the Silver cleansing views (no staging table is written), writes `SILVER.REJECTS` and `CTL.DQ_RESULTS`, and raises an error when a blocking rule fails (DQ-25 reconciliation, DQ-29 reject threshold, or a FAIL_FILE rule). Snowflake then **does not run any downstream task**, so nothing reaches Silver or Gold. On success it returns `PUBLISH`, or `DRY_RUN` for a dry run. The Silver tasks have `WHEN SYSTEM$GET_PREDECESSOR_RETURN_VALUE('T_DQ_GATE') = 'PUBLISH'`, so a dry run stops here with its preview written (FR-12).
5. `T_MERGE_SILVER_MEMBERS` runs **one SCD2 MERGE** from Bronze (§3.9): it closes the current version of every changed member and inserts the new one. `T_PUBLISH_GOLD` then **asserts Silver is sound** (DQ-6: exactly one current row per member) and only then routes the changed members into the Gold country tables. If the assertion fails, Gold is not touched and the run fails; Silver can be rolled back from its snapshot or Time Travel.
6. `T_FINALIZE` is a **finalizer task** (`FINALIZE = T_ROOT_DAILY`): it always runs, success or failure. It closes the run in `CTL.PIPELINE_RUN`, advances `CTL.FEED_WATERMARK` (successful non-dry runs only), resizes the warehouse back, moves loaded files to `processed/`, purges Bronze rows older than `RAW_KEEP_DAYS`, drops expired snapshots, starts the root again if another request is `QUEUED` and, last, sends the **run summary email** (§3.7). The root's `ERROR_INTEGRATION` (Azure Event Grid notification integration) sends the immediate failure alert.
7. Root task settings: `TASK_AUTO_RETRY_ATTEMPTS = 2`, `SUSPEND_TASK_AFTER_NUM_FAILURES = 3`, `ALLOW_OVERLAPPING_EXECUTION = FALSE` (one run at a time). Tasks run on a dedicated warehouse `WH_PIPELINE` (auto-suspend after the run); serverless tasks are an option.

**Re-running and recovering**

- **Resume a failed run** from the failed task: `EXECUTE TASK T_ROOT_DAILY RETRY LAST;` (same `RUN_ID`).
- **Re-run or backfill dates**: `CALL SP_RUN_LOAD('RANGE', '2024-01-10', '2024-01-15');` (§3.2). The earlier `SP_RERUN('20240115')` stays as a one-line wrapper: `SP_RUN_LOAD('RANGE', d, d)`, and `reload => TRUE` maps to `force_reload => TRUE`.
- Re-runs are **idempotent**: the file registry and COPY load history skip files already loaded, the SCD2 MERGE only adds a version when a record is newer than the current one **and** its `RECORD_HASH` differs, and Gold uses MERGE, so running a range twice gives the same result.
- **Undo a bad publish**: `CALL SP_ROLLBACK_RUN(:run_id);` swaps the snapshot taken before that run back in (§3.5). Within the Time Travel window (7 days Silver, 11 days Gold), any table can also be cloned `AT(OFFSET => ...)` / `BEFORE(STATEMENT => ...)`.

**Local equivalent:** the Python CLI (`skypoints run --mode incremental|full|range --from ... --to ... [--dry-run]`) runs the same steps in the same order on DuckDB and writes the same `CTL` tables. It does not imitate the scheduler, warehouse sizing, Time Travel or clones (a snapshot locally is a copy of the DuckDB file).

SQL files: `sql/snowflake/03_ctl.sql` (control tables and seed config), `08_landing_events.sql` (notification integration, stage directory, stream, `T_FILE_ARRIVAL`, `SP_ON_FILES_ARRIVED`), `20_silver_views.sql` (cleansing views), `40_merge_silver.sql` (SCD2 MERGE, redemptions), `50_publish_gold.sql` (Gold tables, country views, history view), `90_tasks.sql` (tasks, `SP_START_RUN`, `SP_FINALIZE`), `91_run_load.sql` (`SP_RUN_LOAD`, `SP_RERUN`, `SP_SET_COUNTRY_ENABLED`, `SP_ROLLBACK_RUN`), `92_notifications.sql` (email integration, `SP_SEND_RUN_SUMMARY`, alerts, resource monitor), `95_retention.sql` (retention settings, purge and snapshot procedures). Tasks are created **suspended**; `ALTER TASK ... RESUME` is a deployment step (children first, root last).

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

**Dry run:** the run loads Bronze, runs every DQ rule and threshold through the Silver cleansing views, then writes a preview to `CTL.STEP_LOG` (rows per country, rejects by reason, members that would get a new version or move country, new countries that would be onboarded) and stops. Files are registered with status `VALIDATED`; the next real run with the same checksums reuses those Bronze rows instead of loading again. No watermark change, no snapshot, no table creation.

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
- **`CTL.FILE_REGISTRY`**: one row per file: name, path, feed, `feed_date`, size, checksum, expected row count from the `H` header (or trailer / manifest, Q-21), rows loaded, status (`REGISTERED`, `VALIDATED`, `LOADED`, `DUPLICATE`, `SUPERSEDED`, `FAILED`), `RUN_ID`. It prevents double loads (same checksum already `LOADED` → `DUPLICATE`, skipped) and lets DQ-12/DQ-25 reconcile the header count against loaded rows. A file with a known name but a **new** checksum is a re-send: it is held with an alert unless the run is a `RANGE` with `force_reload`.
- **`SILVER.REJECTS`**: one table for both feeds. A bad row is quarantined with its raw content, `REASON_CODE` (= DQ rule id, catalogued in `CTL.DQ_RULE`) and detail, instead of failing the load. `REPROCESS_STATUS` lets a fixed row be replayed.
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
FROM SILVER.V_MEMBER_CLEANSED s
JOIN REF.ISO_COUNTRY i ON UPPER(s.COUNTRY_RAW) IN (i.ALPHA3, i.ALPHA2, UPPER(i.SHORT_NAME))
WHERE s.FEED_DATE BETWEEN :from_date AND :to_date
  AND NOT EXISTS (SELECT 1 FROM CTL.COUNTRY_CONTROL c WHERE c.COUNTRY_CODE = i.ALPHA3);
-- then, for each new row: EXECUTE IMMEDIATE 'CREATE TABLE IF NOT EXISTS GOLD.' || target_table
--                                          || ' LIKE GOLD.TABLE_TEMPLATE';

-- Held rows: the cleansing view flags them, the Silver MERGE skips them (no UPDATE, no staging table)
--   IS_HELD = COALESCE(NOT c.IS_ENABLED, FALSE)   -- c = CTL.COUNTRY_CONTROL joined on COUNTRY_CODE
```

#### 3.5 Retention, Time Travel and snapshots (ADR-009, ADR-013)

Time Travel and Fail-safe are charged as storage of the micro-partitions a change replaces. A table rewritten by a daily MERGE keeps paying for every replaced partition for its whole retention window, so each layer gets the shortest window its recovery needs, and data that can be rebuilt is not protected twice:

| Layer | Table type | Time Travel | Fail-safe | Why |
|---|---|---|---|---|
| `BRONZE` | **Transient** | **1 day** | none | Can always be reloaded from the files in the stage; rows purged after `RAW_KEEP_DAYS` (default 7). 1 day is the transient maximum, and more would need a permanent table plus 7 days of Fail-safe: not worth it for reloadable data |
| `SILVER` (member history, redemptions, rejects) | Permanent | **7 days** | 7 days (fixed by Snowflake) | The source of truth: the history cannot be rebuilt once old files have been deleted. Only one stored copy of each member version |
| `GOLD` (country tables) | Permanent | **11 days** | 7 days (fixed) | What consumers read; a longer window lets them see or restore what a table looked like over the last week and a half. Gold can also be rebuilt from `SILVER.V_MEMBER_CURRENT` at any time, which is why it does not need more |
| `GOLD` views | Views | — | — | No storage at all |
| `CTL` | Permanent | 7 days | 7 days | Small; audit trail |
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
- **Clustering** on large tables: `SILVER.MEMBER_HISTORY` and `SILVER.REJECTS` use `CLUSTER BY (COUNTRY_CODE, FEED_DATE)` (low cardinality first, as Snowflake recommends). Bronze has no clustering key: natural load order already groups it by `FEED_DATE`, and automatic reclustering would cost credits on data purged within days. Gold tables hold one country, so they cluster by `FEED_DATE` only once they pass about 1 TB. Clustering health is checked with `SYSTEM$CLUSTERING_INFORMATION` and the "partitions scanned / total" of each step's `QUERY_ID` in `CTL.STEP_LOG`.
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
| Per country | Rows read, inserted, updated, moved in / out, rejected, held, and the country's enabled flag |
| Data quality | Reject % per feed against the soft (warning) and hard (fail) limits in `CTL.DQ_THRESHOLD`; top 5 reject reasons with counts |
| Warnings | New countries onboarded; **daily reminder of every disabled country** (with `DISABLED_REASON` and `until_date`); volume ±30% vs the 7-day average per feed and per country (`VOLUME_DEVIATION_PCT`); orphan redemptions |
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

Silver stores each member version **once**, in `SILVER.MEMBER_HISTORY`. Everything else on the member side is a view over it or a Gold table loaded from it. There is no staging table: cleansing, typing, derivations, DQ flags and dedup are CTEs and views read straight from Bronze, inside the same statement that writes Silver.

```sql
-- 1. Cleansing view: Bronze → typed, standardised, derived, flagged (no storage)
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CLEANSED AS
SELECT r.RUN_ID, r.SOURCE_FILE, r.SOURCE_LINE_NO, r.FEED_DATE,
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
       COALESCE(NOT c.IS_ENABLED, FALSE)                          AS IS_HELD,                      -- FR-16
       /* DQ_REJECT_REASON: first failing REJECT rule id (§7), NULL when the row is clean */
       ...                                                         AS DQ_REJECT_REASON,
       ...                                                         AS DQ_WARNINGS
FROM BRONZE.MEMBER_PROFILE_RAW r
LEFT JOIN CTL.COUNTRY_CONTROL c ON ARRAY_CONTAINS(UPPER(TRIM(r.COUNTRY))::VARIANT, c.ALIASES)
WHERE r.RECORD_TYPE = 'D';
-- Always queried with FEED_DATE BETWEEN :from AND :to (and the run's files), so Bronze is pruned (§3.6).
-- SILVER.V_REDEMPTION_FLAT does the same for redemptions with LATERAL FLATTEN (FR-8).

-- 2. DQ gate (T_DQ_GATE): rejects to SILVER.REJECTS, counts to CTL.DQ_RESULTS, thresholds checked
INSERT INTO SILVER.REJECTS (RUN_ID, FEED_TYPE, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, COUNTRY_CODE,
                            RECORD_KEY, RAW_RECORD, REASON_CODE, SEVERITY)
SELECT :run_id, 'MEMBER', SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, COUNTRY_CODE, MEMBER_ID,
       OBJECT_CONSTRUCT_KEEP_NULL(*), DQ_REJECT_REASON, 'REJECT'
FROM SILVER.V_MEMBER_CLEANSED
WHERE FEED_DATE BETWEEN :from_date AND :to_date AND DQ_REJECT_REASON IS NOT NULL;
-- above MAX_REJECT_PCT → the task returns 'BLOCK': the Silver and Gold tasks are skipped, the run fails (§3.7)

-- 3. SCD2 MERGE (T_MERGE_SILVER_MEMBERS): one statement, the "union" pattern
MERGE INTO SILVER.MEMBER_HISTORY t
USING (
  WITH clean AS (
    SELECT * FROM SILVER.V_MEMBER_CLEANSED
    WHERE FEED_DATE BETWEEN :from_date AND :to_date
      AND DQ_REJECT_REASON IS NULL AND NOT IS_HELD
      AND (:country IS NULL OR COUNTRY_CODE = :country)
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

-- 4. Current view: exactly one row per member (asserted by DQ-6 before Gold is published)
CREATE OR REPLACE VIEW SILVER.V_MEMBER_CURRENT AS
SELECT * EXCLUDE (VALID_TO, IS_CURRENT, CLOSED_BY_RUN_ID) FROM SILVER.MEMBER_HISTORY WHERE IS_CURRENT;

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
```

**Why the history lives in Silver and the tables in Gold.** The history is the one thing that cannot be rebuilt once the old files are gone, so it is stored once, in the layer with 7 days of Time Travel and Fail-safe. The country tables are what the requirement asks for and what consumers read; they hold only the current version and can be rebuilt from `SILVER.V_MEMBER_CURRENT` at any time (`SP_REBUILD_GOLD`: one `INSERT OVERWRITE ... SELECT` per country from the view). The Gold views give the same data with no storage; switching a consumer from a table to a view is a one-line change if storage ever matters more than read speed.

**Cost of the SCD2 MERGE.** A daily MERGE rewrites the micro-partitions that hold the closed versions, and Time Travel (7 days) plus Fail-safe (7 days) keep the replaced partitions. Clustering `MEMBER_HISTORY` by (`COUNTRY_CODE`, `FEED_DATE`) and touching only changed members keeps that to a small share of the table. The documented alternative is **insert-only** history (no `VALID_TO`/`IS_CURRENT` columns; versions ordered by a window in the views): no partition is ever rewritten, so Time Travel costs almost nothing, but every read of the current state pays for a window function. We start with the MERGE version because Gold and consumers read the current state every day (ADR-013).

**Locally (DuckDB)** the same SQL runs with small dialect changes (`QUALIFY`, `MERGE` and `EXCLUDE` are supported; `TRY_TO_DATE` becomes `TRY_STRPTIME`), so the tests cover the real logic.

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
  LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;   -- no clustering key: load order already groups by FEED_DATE (§3.6)

CREATE TRANSIENT TABLE BRONZE.REDEMPTION_RAW (
  RUN_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  PAYLOAD VARIANT, LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) DATA_RETENTION_TIME_IN_DAYS = 1;
```
All-string Bronze is deliberate: a bad date must not fail the COPY of a billion-row file. Rows older than `RAW_KEEP_DAYS` are purged; the files in `processed/` are the archive.

### 5.2 SILVER (cleansed, deduplicated, historised; permanent, 7-day Time Travel)
```sql
-- The only stored member table: one row per member version (SCD2)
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

-- Views (no storage): SILVER.V_MEMBER_CLEANSED, SILVER.V_REDEMPTION_FLAT (Bronze → typed, flagged)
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
  RAW_RECORD VARIANT,                       -- the line (as string) or the JSON object
  REASON_CODE STRING,                       -- DQ rule id, see CTL.DQ_RULE
  REASON_DETAIL STRING, SEVERITY STRING,
  REPROCESS_STATUS STRING DEFAULT 'NEW',    -- NEW / REPROCESSED / IGNORED
  REJECTED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (COUNTRY_CODE, FEED_DATE);
```
Rejects are permanent because Bronze rows are purged after `RAW_KEEP_DAYS`: the quarantine is the only place a rejected record survives until someone reprocesses or ignores it.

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
  -- FILES_CUTOFF_TIME, RUN_SLA_TIME, EXPECTED_FILES_<FEED>, QUIET_MINUTES=15, VOLUME_DEVIATION_PCT=30, ALERT_REPEAT_HOURS=4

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

-- Data quality
CREATE TABLE CTL.DQ_RULE (RULE_ID STRING PRIMARY KEY, DESCRIPTION STRING, SEVERITY STRING, IS_ACTIVE BOOLEAN);
CREATE TABLE CTL.DQ_RESULTS (RUN_ID STRING, RULE_ID STRING, FEED_TYPE STRING, COUNTRY_CODE CHAR(3),
  SEVERITY STRING, FAILED_ROWS NUMBER, CHECKED_ROWS NUMBER, RUN_AT TIMESTAMP_NTZ);
CREATE TABLE CTL.DQ_THRESHOLD (FEED_TYPE STRING, COUNTRY_CODE CHAR(3), RULE_ID STRING,  -- NULL = all
  SOFT_REJECT_PCT NUMBER(5,2),              -- above → warning in the summary
  MAX_REJECT_PCT NUMBER(5,2),               -- above → ACTION
  MIN_ROWS NUMBER, ACTION STRING);          -- FAIL_RUN / WARN
  -- seed: ('MEMBER', NULL, NULL, 0.5, 1.0, 1000, 'FAIL_RUN'), ('REDEMPTION', NULL, NULL, 0.5, 1.0, 1000, 'FAIL_RUN')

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
Snowflake does not enforce PK/UNIQUE; uniqueness is guaranteed by the MERGE logic and checked by `DQ-6` (one current version per member in Silver, one row per member across Gold).

## 6. Functional requirements

### FR-1 Ingest member file to Bronze
- Parse by header names; store every line (H, D, others) with lineage. Never reject at this layer.
- Production: one batch `COPY INTO BRONZE.MEMBER_PROFILE_RAW FROM @BRONZE.LANDING/members/feed_date=YYYYMMDD/` per run, executed by task `T_LOAD_MEMBERS` (ADR-003, ADR-005). COPY INTO's own load history also skips files already loaded in the last 64 days.
- Register each file in `CTL.FILE_REGISTRY` first and skip a file whose checksum is already `LOADED` (idempotency, FR-14).
- **AC:** Given the 5-row sample file, When ingested, Then Bronze has 5 `D` rows + 1 `H` row, each with `SOURCE_LINE_NO`. Re-ingesting the same file adds 0 rows and logs `SKIPPED`.

### FR-2 Ingest JSON feed to Bronze
- One Bronze row per member object (VARIANT). Malformed JSON lines go to `SILVER.REJECTS` with `DQ-20`; the rest of the file still loads.
- **AC:** Given the sample JSON, Then Bronze has 1 row; Given an NDJSON file with 1 malformed line out of 3, Then 2 Bronze rows and 1 reject.

### FR-3 Standardise and type (Silver cleansing view)
- Done by the view `SILVER.V_MEMBER_CLEANSED` over Bronze (§3.9); nothing is stored until the Silver MERGE.
- Trim whitespace; empty string and literal `NULL`/`null` → SQL NULL.
- Dates: `YYYYMMDD` for Enrollment/Last Flight; DOB `MMDDYYYY`, left-padding to 8 digits if 7 (`3051985` → `03051985`). Use `TRY_TO_DATE`; an unparsable date becomes NULL + a DQ outcome (see §7).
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
- At the end of each run print and persist: rows received / loaded / rejected / held per feed, rejects by rule, new versions, members moved, rows per country table.
- **AC:** received = loaded + rejected + held for every file (BO-3).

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
- Every rejected row lands in `SILVER.REJECTS` with `REASON_CODE` = DQ rule id and its raw content; the run continues. `CTL.DQ_THRESHOLD` sets a soft (warn) and a hard (fail) reject % per feed, optionally per country or rule.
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
- Three layers: `BRONZE` (transient, as received), `SILVER` (permanent: `MEMBER_HISTORY`, `REDEMPTION`, `REJECTS`, plus views), `GOLD` (permanent: country tables and views). No persisted staging and no separate member master.
- Every past version of a member stays queryable in `SILVER.MEMBER_HISTORY` / `GOLD.V_MEMBER_HISTORY`; Gold can be rebuilt from `SILVER.V_MEMBER_CURRENT`.
- **AC:** After 3 daily runs, `GOLD.V_INDIA` and `GOLD.TABLE_INDIA` return the same rows. Truncating every Gold table and running the Gold publish for all members restores them exactly. `V_MEMBER_HISTORY` shows 223457 in USA then IND with `IS_COUNTRY_MOVE = TRUE` on the second version.

## 7. Data validations

Severity: **REJECT** = row excluded from Silver and Gold and written to `SILVER.REJECTS` with the rule id as reason code; **WARN** = row loaded, issue recorded in `DQ_WARNINGS` and `CTL.DQ_RESULTS`; **FAIL_FILE** = whole file rejected, run stops.

| ID | Check | Severity | Triggered by sample? |
|---|---|---|---|
| DQ-1 | Member Name not null/blank | REJECT | |
| DQ-2 | Member ID not null/blank | REJECT | |
| DQ-3 | Enrollment Date not null and valid `YYYYMMDD` | REJECT | AUS `2021-13-13` |
| DQ-4 | Field length ≤ spec (Name 255, ID 18, Tier 5, State 5, Country 5) | REJECT | |
| DQ-5 | Member ID is digits only and length within expected range (configurable, default 6) | WARN | `22345`, `2256` |
| DQ-6 | Key uniqueness: exactly one current version per `MEMBER_ID` in `SILVER.MEMBER_HISTORY`, no overlapping `VALID_FROM`/`VALID_TO`, one row per member across Gold tables (asserted before and after the Gold publish) | FAIL run (Gold not published) | |
| DQ-7 | Duplicate `MEMBER_ID` within the same file (resolved by latest-wins, but counted) | WARN | |
| DQ-8 | Same `MEMBER_ID` with different `MEMBER_NAME` across records | WARN | |
| DQ-9 | Country maps to a configured country via `CTL.COUNTRY_CONTROL` aliases, or is a valid ISO code (then auto-onboarded, DQ-27) | REJECT→quarantine | `PHIL`, `AU` map via alias; non-ISO codes rejected |
| DQ-10 | Optional dates (Last Flight, DOB) parse if present | WARN (set NULL) | AUS DOB `NULL` |
| DQ-11 | Record type ∈ {H, D, T} | REJECT line | |
| DQ-12 | Exactly one header, first line; record count in the `H` header / trailer / manifest (if present, Q-21) = `D` lines received, stored in `CTL.FILE_REGISTRY.EXPECTED_ROWS` | FAIL_FILE | |
| DQ-13 | Header contains all mandatory columns | FAIL_FILE | |
| DQ-14 | Field count of each D row = header field count | REJECT | |
| DQ-15 | Date logic: DOB < Enrollment ≤ Last Flight ≤ Feed date; no future dates | WARN | |
| DQ-16 | Age plausible (0–120); member age ≥ minimum enrollment age (configurable) | WARN | |
| DQ-17 | Tier Code ∈ REF.TIER | WARN | |
| DQ-18 | Is_Active ∈ {A, I} (configurable) | WARN | |
| DQ-19 | Post Code: string, pattern per country if configured (not INT) | WARN | |
| DQ-20 | JSON line parses; `member_id`, `txn_id` present | REJECT | |
| DQ-21 | `miles_redeemed` integer > 0; `status` ∈ {PENDING, COMPLETED, CANCELLED, FAILED} | REJECT / WARN | |
| DQ-22 | `txn_id` unique within a feed | WARN (latest wins) | |
| DQ-23 | `txn_date` ≤ `feed_date` | WARN | |
| DQ-24 | Redemption `member_id` exists in `SILVER.V_MEMBER_CURRENT` (orphan check) | WARN | |
| DQ-25 | Reconciliation: received = loaded + rejected + held per file | FAIL run | |
| DQ-26 | Optional non-mandatory columns preserved: cleansed null-rate per column vs Bronze (catches the Agent_Name loss seen in the staging sample) | WARN | Agent_Name blank in 4/5 staging rows |

| DQ-27 | New valid ISO country auto-onboarded (table created) | WARN (in summary) | |
| DQ-28 | File already loaded (same checksum) or re-sent with a new checksum | SKIP + WARN / alert | |
| DQ-29 | Reject rate above the soft / hard limit in `CTL.DQ_THRESHOLD` | WARN / FAIL run | |
| DQ-30 | Volume per feed or country deviates more than `VOLUME_DEVIATION_PCT` from the 7-day average | WARN (in summary) | |

Rules live in code as small, individually tested functions or SQL snippets registered in one place (`dq/rules.py`), each with `rule_id`, `severity`, `description`, and are mirrored in `CTL.DQ_RULE` so a reason code in `SILVER.REJECTS` always has a description.

## 8. Non-functional requirements

| ID | Requirement | How |
|---|---|---|
| NFR-1 Scale | Billions of rows/day | Daily batch `COPY INTO` (only the run's `feed_date` folders, `ON_ERROR = CONTINUE` into Bronze strings) from many compressed files (100–250 MB each) in parallel; set-based SQL only, no row-by-row Python in prod; partition-aware steps and `CLUSTER BY (COUNTRY_CODE, FEED_DATE)` on large tables; warehouse sized per mode (§3.6) |
| NFR-2 Incremental | Cost ∝ daily volume | Only the day's Bronze rows are read; the SCD2 MERGE adds versions only for changed members (`RECORD_HASH`) and Gold touches only those; no full rebuilds |
| NFR-3 Idempotent | Safe re-runs | File checksum in `CTL.FILE_REGISTRY`; SCD2 MERGE adds a version only for a newer, different record; Gold MERGE; per-run `RUN_ID`; deterministic `as_of` = feed date |
| NFR-4 Observability | Explain every number | `CTL.PIPELINE_RUN`, `STEP_LOG`, `FILE_REGISTRY`, `DQ_RESULTS`, run summary email, structured logs (JSON) |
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
├── config/ countries.yaml  tiers.yaml  pipeline.yaml
├── sql/
│   ├── snowflake/  00_schemas.sql 01_bronze.sql 02_silver.sql 03_ctl.sql 05_gold.sql 08_landing_events.sql
│   │               10_load_bronze.sql 20_silver_views.sql 30_dq.sql 40_merge_silver.sql 50_publish_gold.sql
│   │               60_redemptions.sql 70_gold_views.sql 90_tasks.sql 91_run_load.sql 92_notifications.sql 95_retention.sql
│   └── duckdb/     (same names, DuckDB dialect, executed by tests and local runs)
├── src/skypoints/
│   ├── cli.py  config.py  pipeline.py (orchestrates steps)
│   ├── ingest/ flat_file.py  json_feed.py  excel_adapter.py
│   ├── transform/ standardise.py  derive.py  scd2.py  publish_gold.py
│   ├── dq/ rules.py  runner.py
│   ├── control/ runs.py  file_registry.py  countries.py  summary.py   (CTL tables, load modes, run summary)
│   └── db.py (thin engine wrapper: DuckDB now, Snowflake connector pluggable)
├── tests/
│   ├── unit/ (pure functions: date parsing, age, stale, country mapping, each DQ rule)
│   ├── integration/ (end-to-end on DuckDB with fixtures)
│   └── fixtures/ members_sample.txt  redemptions_sample.json  day2_moves.txt  bad_rows.txt ...
├── data/sample/ (sample inputs incl. converted Excel samples)
└── scripts/ generate_data.py  convert_excel.py
```

## 10. Test plan (TDD)

- **Unit** (fast, no DB): date parsing incl. 7-digit DOB, age on/around birthday, stale at 90/91 days and NULL, country alias mapping, ID checks, each DQ rule true/false case.
- **Integration** (DuckDB in-memory): sample file → expected rows per country table; two-day move scenario (two Silver versions, one Gold row, mover changes table); re-run idempotency (no extra versions); JSON flatten + status update; orphan redemptions; reconciliation.
- **Golden test**: the exact sample in the interface specification → expected `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES`, `TABLE_CANADA`, `TABLE_AUSTRALIA` contents and DQ warnings (IDs `22345`, `2256`).
- **Excel fixtures**: AUS/IND/USA via adapter → `Mike` ends in AUS only (latest flight 2022-08-01); Jonnathan rejected (DQ-3); AUS Mike DOB NULL → AGE NULL.
- **Property-style**: random valid rows never land in more than one country table; a `RANGE` over any window gives the same current rows and the same history as processing the days one by one; at most one current version per member and no overlapping validity ranges.
- **SCD2 and Gold** (DuckDB): unchanged record adds no version; older record adds no version; three changes in one range give three chained versions; Gold equals `V_MEMBER_CURRENT` per country; Gold rebuilt from Silver equals Gold loaded incrementally; `COUNTRY_AT_TXN` picks the version valid on the transaction date.
- **Operability** (DuckDB): INCREMENTAL catch-up of two days and watermark; RANGE idempotency; dry run changes nothing; duplicate file skipped; reject threshold fails the gate; new ISO country onboarded, non-ISO rejected; disabled country held then replayed; run summary status ✅/⚠/❌ and alert dedupe.
- Test names reference requirement IDs. CI command: `make test` (ruff + pytest + coverage).

## 11. Milestones (= commit plan, small incremental commits)

1. Scaffold: pyproject, ruff, pytest, Makefile, empty CLI. *(commit)*
2. Reference config: countries + aliases, tiers; tests for mapping. *(commit)*
3. Flat-file parser to Bronze (header-driven, lineage, record types) — FR-1, DQ-11..14. *(commit per rule group)*
4. Silver cleansing view: standardisation + typing — FR-3, DQ-1..5, DQ-10. *(commits)*
5. Derived columns — FR-4, FR-5. *(commit)*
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
