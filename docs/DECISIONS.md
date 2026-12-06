# Architecture Decision Records

Short records of the design decisions, so the reasoning behind the design stays visible. Status is one of Proposed, Accepted, Superseded.

---

## ADR-001 — Snowflake for production, DuckDB for local development and tests

- **Status:** Accepted
- **Context:** Snowflake is the target warehouse. Tests and local runs must work on a laptop or CI runner without a cloud account.
- **Decision:** Write the production SQL for Snowflake (`sql/snowflake/`). Run the same logic on DuckDB (`sql/duckdb/`) for tests and local runs.
- **Consequences:** Two SQL dialects to keep in step (differences are commented). Spark is not used; it stays an option only for pre-processing files Snowflake can't load directly.

## ADR-002 — Country tables as physical tables (views as the alternative)

- **Status:** Proposed
- **Context:** The business asks for country tables (`Table_India`, ...). A member must be in exactly one.
- **Decision:** Physical tables listed in `CTL.COUNTRY_CONTROL` (was `REF.COUNTRY`; see ADR-008), refreshed incrementally from `CORE.MEMBER_MASTER`; a moved member is deleted from the old country table.
- **Alternative:** Secure views over `MEMBER_MASTER` filtered by country. Guarantees one country per member by construction and stores no copies.
- **Consequences:** Tables need the delete-from-old-country step and the DQ-6 uniqueness check.

## ADR-003 — Daily batch COPY INTO for ingestion; Snowpipe as fallback

- **Status:** Accepted (2026-12-05)
- **Context:** The source system delivers "two feeds every day" (member flat file and redemption JSON). The `HHMMSSTT` in the file name is the only hint that a day may have several files. Volume is billions of rows per day. Nothing in the requirements asks for near-real-time data.
- **Decision:** A Snowflake Tasks DAG (ADR-005) starts **one run per `feed_date`** once the day's files are in the stage. The run executes a **batch `COPY INTO`** for each feed, scoped to that day's path (e.g. `@landing/members/feed_date=YYYYMMDD/`), then the rest of the pipeline (STG → DQ gate → CORE → country tables).
- **Why:**
  - Matches the daily delivery in the interface specification.
  - One run = one `RUN_ID` = one reconciliation (received = loaded + rejected + held), which makes the DQ gate and re-runs simple.
  - COPY INTO loads many compressed files in parallel on a warehouse sized for the batch, then the warehouse suspends: predictable cost.
  - COPY INTO keeps 64 days of load history and skips files already loaded; together with the checksums in `CTL.FILE_REGISTRY` (was `AUDIT.LOAD_LOG`; see ADR-007) this gives idempotent re-runs.
  - Easy to run locally and to backfill (re-run any `feed_date`).
- **Fallback — Snowpipe auto-ingest:** switch if the Source System starts sending files throughout the day and must be queryable within minutes. Azure Event Grid notifications (via a Snowflake notification integration) trigger Snowpipe, which loads each file into the same RAW tables as it lands. The downstream steps then run on a schedule or via Streams + Tasks over newly arrived RAW rows. **Only the landing step changes; RAW onwards is identical.**
- **Resolved (ADR-012):** the run is started by file-arrival events, and a day is complete when both feeds have their `_SUCCESS` marker (fallback: configured file count plus a quiet period). The daily CRON run stays as a safety net at the cut-off.

## ADR-004 — Azure Blob Storage landing zone, read by Snowflake through an external stage

- **Status:** Accepted (2026-12-05)
- **Context:** The interface specification says the Source System "gives us two feeds every day" but never says where the files are put or which cloud is used.
- **Decision:** The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)**, container `skypoints-landing`, partitioned as `members/feed_date=YYYYMMDD/` and `redemptions/feed_date=YYYYMMDD/`. Snowflake (account in the same Azure region) reads them through a **storage integration** and an **external stage** `RAW.LANDING`; the batch `COPY INTO` of ADR-003 reads from that stage.
- **Why:**
  - Files go straight from storage into Snowflake: no server of ours in the data path, no size limit beyond Snowflake's.
  - The storage integration uses an Azure service principal with RBAC, so no keys or SAS tokens appear in SQL or code.
  - Partitioning by `feed_date` lets each run's COPY read only that day's path, and makes backfills a path change.
  - Same region avoids egress cost and latency.
  - Blob lifecycle rules handle retention: after a successful run files move to `processed/`, go to the cool tier, then are deleted after the agreed retention.
- **Alternatives:** AWS S3 or GCS work the same way (only the stage URL and integration change). Snowflake internal stage (`PUT`) was rejected: it needs a client to upload billions of rows a day and couples the source to Snowflake.
- **Local runtime:** DuckDB reads `data/landing/` with the same folder layout, so only the base path differs.
- **Event notifications (ADR-012):** Azure Event Grid → Storage Queue → Snowflake notification integration keeps the stage's directory table current and starts the run. The Snowpipe fallback (ADR-003) would reuse the same pattern.

## ADR-005 — Snowflake Tasks as the scheduler and orchestrator

- **Status:** Accepted (2026-12-05)
- **Context:** Every step after the files land runs inside Snowflake (COPY INTO, SQL transforms, MERGE). The run is once a day per `feed_date`.
- **Decision:** Orchestrate with a **Snowflake Tasks DAG**: root task `T_ROOT_DAILY` on a CRON schedule → parallel COPY tasks → stage → DQ gate → member and redemption MERGE → country routing, plus a finalizer task. Each task calls one stored procedure. Details and the re-run procedure: [ARCHITECTURE.md](ARCHITECTURE.md#orchestration-snowflake-tasks-dag).
- **Why:**
  - No extra platform to host, secure or pay for; scheduling lives next to the data and uses the same RBAC.
  - Task dependencies give "stop on failure" for free: a failed DQ gate prevents publishing.
  - Finalizer task, auto-retry, `EXECUTE TASK ... RETRY LAST` and `TASK_HISTORY` / `COMPLETE_TASK_GRAPHS` cover recovery and monitoring.
  - Failure alerts go through an Azure Event Grid notification integration (`ERROR_INTEGRATION`).
- **Alternatives:** Airflow or Azure Data Factory. Worth it only if the pipeline must coordinate systems outside Snowflake (e.g. waiting on the Source System's API or running non-SQL jobs). Not needed here.
- **Consequences:** Pipeline SQL must be deployable as stored procedures; tasks are created suspended and resumed as a deployment step. The local runtime uses the Python CLI to run the same steps in order.
- **Update (ADR-006):** manual re-runs now go through `SP_RUN_LOAD`, which queues a `CTL.RUN_REQUEST` that the root task picks up; `SP_RERUN` remains as a wrapper. `AUDIT.RUN_CONTROL` is replaced by `CTL.RUN_REQUEST` + `CTL.PIPELINE_RUN`.
- **Update (ADR-012):** the root task is normally started by the triggered task `T_FILE_ARRIVAL` when the day's files are complete; its CRON schedule moves to the cut-off time and acts as a safety net.

## ADR-006 — One load entry point with INCREMENTAL, RANGE and FULL modes, plus a dry run

- **Status:** Accepted (2026-12-05)
- **Context:** Besides the daily run, operators need to backfill, replay late or corrected files, rebuild after a logic change, and test a new file without publishing it. One-off scripts for each case are how pipelines drift and break.
- **Decision:** `SP_RUN_LOAD(mode, from_date, to_date, country_code, force_reload, dry_run)` writes a `CTL.RUN_REQUEST` and starts the Tasks DAG; the root task runs the oldest request, or an `INCREMENTAL` run from `CTL.FEED_WATERMARK` when there is none. `RANGE` replays from RAW (or re-COPYs from `processed/` with `FORCE = TRUE`) through the same latest-wins MERGE; `FULL` rebuilds into `*_BUILD` tables and swaps them in. A dry run stops after the DQ gate (conditional tasks on `SYSTEM$GET_PREDECESSOR_RETURN_VALUE`) and writes a preview. `SP_RERUN` becomes a wrapper.
- **Why:** Latest-wins is a deterministic maximum, so any window can be processed in one set-based pass and re-running it is idempotent. One code path for all modes means backfills are tested every day by the daily run. The watermark makes catch-up after an outage automatic.
- **Consequences:** A `RANGE` cannot retract a wrong *newer* record; that needs a rollback (ADR-009) then a replay, or a `FULL`. `FULL` needs files outside the Azure archive tier. Intermediate moves inside a multi-day range are not kept (SCD2, Q-4).

## ADR-007 — Control schema: run audit, file registry, single rejects table with thresholds

- **Status:** Accepted (2026-12-05)
- **Context:** "Explain every number" (NFR-4) and safe re-runs need more than a load log: who ran what, what each step did, which files were loaded, and why rows were dropped.
- **Decision:** A `CTL` schema with `PIPELINE_RUN` (one row per run: mode, range, status, requested by, trigger, times, totals), `STEP_LOG` (rows read / inserted / updated / deleted / rejected / held per step, with `QUERY_ID`), `FILE_REGISTRY` (name, checksum, header row count, status, run), `DQ_RULE`, `DQ_RESULTS`, `DQ_THRESHOLD`. Rejects go to one table, `STG.REJECTS`, with `REASON_CODE` = DQ rule id, instead of failing the load. A soft and a hard reject % per feed (optionally per country/rule) live in `CTL.DQ_THRESHOLD`; above the hard limit the DQ gate fails the run (DQ-29). Replaces `AUDIT.LOAD_LOG`, `AUDIT.RUN_CONTROL` and the two `REJECTS.*` tables.
- **Why:** The file registry stops double loads even after COPY's 64-day load history expires, catches the same content under a new name, and reconciles the header count against loaded rows. One rejects table is simpler to report on and replay. Thresholds turn "some bad rows" into a decision made in config, not code.
- **Consequences:** Every procedure must write its `STEP_LOG` row (a small helper does it). The `H` header count depends on the source agreeing to send one (Q-21).

## ADR-008 — Country control table with auto-onboarding and an on/off switch per country

- **Status:** Accepted (2026-12-05)
- **Context:** New countries appear over time, and the business sometimes needs to stop loading one country for a few days (e.g. the source sent bad data for it) without stopping the whole pipeline.
- **Decision:** `CTL.COUNTRY_CONTROL` lists every country, its aliases, its table and an `IS_ENABLED` switch with `DISABLED_UNTIL` and a reason. A country code that is a valid ISO-3166 code (`REF.ISO_COUNTRY`) but not configured is **onboarded automatically**: registered and its table created from `COUNTRY.TABLE_TEMPLATE` in the publish phase, with a warning in the run summary. Non-ISO codes are still rejected (DQ-9). A disabled country's incoming rows are **held** in STG (`PUBLISH_STATUS = 'HELD'`) and replayed by a country-filtered `RANGE` when it is re-enabled; members leaving it are still removed from its table.
- **Why:** No code change or deployment for a new country; the ISO check stops typos from creating tables. Holding instead of dropping means nothing is lost while a country is paused, and the one-country-per-member invariant is never broken.
- **Alternatives:** Reject unknown countries until someone adds them by hand (safer, but a new market silently piles up rejects); drop rows of disabled countries (simpler, but loses data).
- **Consequences:** `REF.COUNTRY` is folded into `CTL.COUNTRY_CONTROL`. Reconciliation becomes received = loaded + rejected + held. The run summary reminds daily about every disabled country so a pause is never forgotten.

## ADR-009 — Short Time Travel per layer, RAW purge, zero-copy snapshots before big reloads

- **Status:** Accepted (2026-12-05)
- **Context:** At billions of rows a day, Time Travel and Fail-safe storage on tables rewritten daily is a large, invisible cost. Long retention is not needed where data can be rebuilt.
- **Decision:** RAW and STG are **transient** with 1 day of Time Travel and no Fail-safe (the 1–3 day range asked for RAW: Snowflake caps transient tables at 1 day, and 3 days would need a permanent table plus 7 days of Fail-safe, which is not worth it when RAW can be reloaded from the files); RAW rows are purged after `RAW_KEEP_DAYS`, the files in `processed/` being the archive (hot → cool → archive tier). `CORE` keeps 7 days and `COUNTRY` 4 days (config 4–7) on permanent tables. Before every `FULL` or `RANGE` run, `MEMBER_MASTER`, `REDEMPTION` and the country tables are cloned (zero-copy) into `SNAP`, registered in `CTL.SNAPSHOT_REGISTRY`, and dropped after `SNAPSHOT_KEEP_DAYS`. `SP_ROLLBACK_RUN` swaps them back instantly.
- **Why:** Recovery for RAW comes from the files, so paying for RAW Time Travel and Fail-safe buys nothing. Clones are metadata-only until the source changes, so a snapshot costs roughly what the reload rewrites, for a few days. `ALTER TABLE ... SWAP WITH` makes rollback a metadata operation.
- **Consequences:** Snowflake caps transient tables at 1 day of Time Travel, so the 4–7 day window for country tables needs permanent tables, which also carry a fixed 7-day Fail-safe; making them transient (1 day) is the cheaper option if the window is not needed, since they can be rebuilt from the master. Time Travel above 1 day needs Enterprise edition (A-21).

## ADR-010 — Partition-aware processing, clustering on (COUNTRY_CODE, FEED_DATE), warehouse sized per mode

- **Status:** Accepted (2026-12-05)
- **Context:** The daily run must cost in proportion to the day's volume; backfills and full rebuilds are 10–1000× larger than a daily run.
- **Decision:** Every step filters to the run's `feed_date` folders and dates (and `RUN_ID` / `LAST_RUN_ID`). Large tables (`MEMBER_MASTER`, `STG.MEMBER_PROFILE`, `STG.REJECTS`) are clustered on `(COUNTRY_CODE, FEED_DATE)`; RAW has no clustering key (load order already groups it); country tables get one only past about 1 TB. `SP_START_RUN` resizes the dedicated `WH_PIPELINE` to the size configured for the mode (e.g. INCREMENTAL M, RANGE L, FULL XL) with `WAIT_FOR_COMPLETION = TRUE`; the finalizer, which always runs, sets it back.
- **Why:** Pruning is what keeps a billion-row table cheap to query; automatic clustering costs credits, so it is applied only where queries filter on those columns. A dedicated warehouse and non-overlapping runs make resizing safe.
- **Consequences:** Clustering depth and "partitions scanned" are watched through `STEP_LOG.QUERY_ID`. Sizes are starting points to tune.

## ADR-011 — One run summary email per run; immediate alerts only for urgent events

- **Status:** Accepted (2026-12-05)
- **Context:** Alerting on every warning floods the inbox and gets ignored; alerting only on failure hides slow drifts (rising rejects, a forgotten disabled country, volume drops).
- **Decision:** `T_FINALIZE` sends **one consolidated summary email for every run** (success, failure, dry run) with status ✅ / ⚠ / ❌ in the subject: header, files, per-country counts, DQ against soft/hard limits with top reasons, warnings (new countries, daily reminder of disabled countries, volume ±30% vs 7-day average), cost, watermark and snapshot. **Immediate alerts** go out on their own only for: run failed or blocked (step error, retries exhausted, DQ gate), files missing at the cut-off, run overdue, and a Resource Monitor cost spike. Recipients and switches live in `CTL.NOTIFICATION_CONFIG`; `CTL.ALERT_LOG` deduplicates alerts and sends a recovery notice. Email goes through an email notification integration and `SYSTEM$SEND_EMAIL`; time-based checks are Snowflake `ALERT` objects.
- **Why:** One email answers "did last night's run work, and is anything drifting?" at a glance. The missing-files and overdue alerts exist because no run means no summary, and silence must never look like success.
- **Alternatives:** Slack/Teams or PagerDuty via a webhook notification integration: a new `CHANNEL` value, same tables.
- **Consequences:** Thresholds (cut-off, SLA, credit quota, volume %) must be agreed with operations (Q-22). The summary is built from the CTL tables, so it is only as good as the step logging (ADR-007).

## ADR-012 — Event-driven start: Event Grid → Storage Queue → notification integration → auto-refreshed stage → triggered task

- **Status:** Accepted (2026-12-06)
- **Context:** With only a CRON root task, the run either starts too early (files not complete, nothing to do) or too late (country tables ready hours after the files landed), and the stage's directory table is only as fresh as the last manual `ALTER STAGE ... REFRESH`. When the day's files are complete was also an open point (ADR-003, Q-14).
- **Decision:** An **Azure Event Grid** subscription on the landing storage account, filtered to `BlobCreated` / `BlobDeleted` under `members/` and `redemptions/` (not `processed/`), sends events to an **Azure Storage Queue**. A Snowflake **notification integration** (`TYPE = QUEUE`, `NOTIFICATION_PROVIDER = AZURE_STORAGE_QUEUE`) reads it; its service principal gets *Storage Queue Data Contributor* on the queue. The external stage has `DIRECTORY = (ENABLE = TRUE, AUTO_REFRESH = TRUE, NOTIFICATION_INTEGRATION = ...)`. A **stream on the directory table** feeds a **triggered task** `T_FILE_ARRIVAL` (`WHEN SYSTEM$STREAM_HAS_DATA`, serverless), which registers the files in `CTL.FILE_REGISTRY` and, when both feeds of a `feed_date` have their `_SUCCESS` marker (fallback: expected file count from config plus a quiet period), queues an `INCREMENTAL` request and runs `EXECUTE TASK T_ROOT_DAILY`. The existing batch `COPY INTO` DAG (ADR-003, ADR-005) is unchanged. `T_ROOT_DAILY` keeps a CRON schedule **at the cut-off as a safety net**: it refreshes the directory itself, loads any complete day an event missed, and otherwise leaves the `FILES_MISSING` alert to fire (ADR-011).
- **Why:**
  - Country tables are ready as soon as the source is done, not at a fixed guess, with no polling cost: the triggered task runs only when files arrive.
  - The directory table (file names, sizes, MD5) is always current, which the file registry and the completeness check rely on.
  - No secrets anywhere: Azure consent + RBAC for the queue, as for the storage integration.
  - Still one batch run per day, so reconciliation, the DQ gate and the summary email work as before; a partial day is never loaded.
  - The same Event Grid → queue → notification integration pattern is what Snowpipe auto-ingest needs, so the fallback in ADR-003 becomes a small change (a pipe with its own queue and integration; Snowflake advises one integration per queue).
- **Alternatives:** CRON only (simple, but late or wasted runs and a stale directory); polling `LIST @stage` every few minutes (costs warehouse time all day, and listing slows down as the container grows); Snowpipe for loading (per-file loads, no single daily reconciliation; kept as the fallback).
- **Consequences:** Needs the Event Grid resource provider, a GPv2 account for the queue and the same Azure region for storage, queue and Snowflake (A-26). The Source System must write a `_SUCCESS` marker last (A-25, Q-14). Events can be missed or duplicated, so the arrival procedure is idempotent and the cut-off run plus `RUN_OVERDUE` / `FILES_MISSING` alerts cover gaps. Locally there are no events: runs are started by hand or by `skypoints watch`.
