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
- **Decision:** Physical tables listed in `CTL.COUNTRY_CONTROL` (was `REF.COUNTRY`; see ADR-008), in the `GOLD` layer, refreshed incrementally from `SILVER.V_MEMBER_CURRENT` (ADR-013); a moved member is deleted from the old country table.
- **Alternative, kept ready:** views `GOLD.V_<COUNTRY>` over `SILVER.V_MEMBER_CURRENT` filtered by country. They guarantee one country per member by construction and store no copies; switching a consumer is a one-line change.
- **Consequences:** Tables need the delete-from-old-country step and the DQ-6 uniqueness check. They can be rebuilt from Silver at any time.

## ADR-003 — Daily batch COPY INTO for ingestion; Snowpipe as fallback

- **Status:** Accepted (2026-12-05)
- **Context:** The source system delivers "two feeds every day" (member flat file and redemption JSON). The `HHMMSSTT` in the file name is the only hint that a day may have several files. Volume is billions of rows per day. Nothing in the requirements asks for near-real-time data.
- **Decision:** A Snowflake Tasks DAG (ADR-005) starts **one run per `feed_date`** once the day's files are in the stage. The run executes a **batch `COPY INTO`** for each feed, scoped to that day's path (e.g. `@landing/members/feed_date=YYYYMMDD/`), then the rest of the pipeline (Bronze → DQ gate → Silver SCD2 MERGE → Gold country tables, ADR-013).
- **Why:**
  - Matches the daily delivery in the interface specification.
  - One run = one `RUN_ID` = one reconciliation (received = loaded + rejected + held), which makes the DQ gate and re-runs simple.
  - COPY INTO loads many compressed files in parallel on a warehouse sized for the batch, then the warehouse suspends: predictable cost.
  - COPY INTO keeps 64 days of load history and skips files already loaded; together with the checksums in `CTL.FILE_REGISTRY` (was `AUDIT.LOAD_LOG`; see ADR-007) this gives idempotent re-runs.
  - Easy to run locally and to backfill (re-run any `feed_date`).
- **Fallback — Snowpipe auto-ingest:** switch if the Source System starts sending files throughout the day and must be queryable within minutes. Azure Event Grid notifications (via a Snowflake notification integration) trigger Snowpipe, which loads each file into the same Bronze tables as it lands. The downstream steps then run on a schedule or via Streams + Tasks over newly arrived Bronze rows. **Only the landing step changes; Bronze onwards is identical.**
- **Resolved (ADR-012):** the run is started by file-arrival events, and a day is complete when both feeds have their `_SUCCESS` marker (fallback: configured file count plus a quiet period). The daily CRON run stays as a safety net at the cut-off.

## ADR-004 — Azure Blob Storage landing zone, read by Snowflake through an external stage

- **Status:** Accepted (2026-12-05)
- **Context:** The interface specification says the Source System "gives us two feeds every day" but never says where the files are put or which cloud is used.
- **Decision:** The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)**, container `skypoints-landing`, partitioned as `members/feed_date=YYYYMMDD/` and `redemptions/feed_date=YYYYMMDD/`. Snowflake (account in the same Azure region) reads them through a **storage integration** and an **external stage** `BRONZE.LANDING`; the batch `COPY INTO` of ADR-003 reads from that stage.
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
- **Decision:** `SP_RUN_LOAD(mode, from_date, to_date, country_code, force_reload, dry_run)` writes a `CTL.RUN_REQUEST` and starts the Tasks DAG; the root task runs the oldest request, or an `INCREMENTAL` run from `CTL.FEED_WATERMARK` when there is none. `RANGE` replays from Bronze (or re-COPYs from `processed/` with `FORCE = TRUE`) through the same SCD2 MERGE (ADR-013); `FULL` rebuilds into `*_BUILD` tables and swaps them in. A dry run stops after the DQ gate (conditional tasks on `SYSTEM$GET_PREDECESSOR_RETURN_VALUE`) and writes a preview. `SP_RERUN` becomes a wrapper.
- **Why:** Latest-wins is a deterministic maximum, so any window can be processed in one set-based pass and re-running it is idempotent. One code path for all modes means backfills are tested every day by the daily run. The watermark makes catch-up after an outage automatic.
- **Consequences:** A `RANGE` cannot retract a wrong *newer* record; that needs a rollback (ADR-009) then a replay, or a `FULL`. `FULL` needs files outside the Azure archive tier. Intermediate moves inside a multi-day range are not kept (SCD2, Q-4).

## ADR-007 — Control schema: run audit, file registry, single rejects table with thresholds

- **Status:** Accepted (2026-12-05)
- **Context:** "Explain every number" (NFR-4) and safe re-runs need more than a load log: who ran what, what each step did, which files were loaded, and why rows were dropped.
- **Decision:** A `CTL` schema with `PIPELINE_RUN` (one row per run: mode, range, status, requested by, trigger, times, totals), `STEP_LOG` (rows read / inserted / updated / deleted / rejected / held per step, with `QUERY_ID`), `FILE_REGISTRY` (name, checksum, header row count, status, run), `DQ_RULE`, `DQ_RESULTS`, `DQ_THRESHOLD`. Rejects go to one table, `SILVER.REJECTS` (permanent, since Bronze rows are purged), with `REASON_CODE` = DQ rule id, instead of failing the load. A soft and a hard reject % per feed (optionally per country/rule) live in `CTL.DQ_THRESHOLD`; above the hard limit the DQ gate fails the run (DQ-29). Replaces `AUDIT.LOAD_LOG`, `AUDIT.RUN_CONTROL` and the two `REJECTS.*` tables.
- **Why:** The file registry stops double loads even after COPY's 64-day load history expires, catches the same content under a new name, and reconciles the header count against loaded rows. One rejects table is simpler to report on and replay. Thresholds turn "some bad rows" into a decision made in config, not code.
- **Consequences:** Every procedure must write its `STEP_LOG` row (a small helper does it). The `H` header count depends on the source agreeing to send one (Q-21).

## ADR-008 — Country control table with auto-onboarding and an on/off switch per country

- **Status:** Accepted (2026-12-05)
- **Context:** New countries appear over time, and the business sometimes needs to stop loading one country for a few days (e.g. the source sent bad data for it) without stopping the whole pipeline.
- **Decision:** `CTL.COUNTRY_CONTROL` lists every country, its aliases, its table and an `IS_ENABLED` switch with `DISABLED_UNTIL` and a reason. A country code that is a valid ISO-3166 code (`REF.ISO_COUNTRY`) but not configured is **onboarded automatically**: registered and its table created from `GOLD.TABLE_TEMPLATE` in the publish phase, with a warning in the run summary. Non-ISO codes are still rejected (DQ-9). A disabled country's incoming rows are **held**: flagged `IS_HELD` by the Silver cleansing view, skipped by the Silver MERGE, kept in Bronze (or in `processed/` after `RAW_KEEP_DAYS`) and replayed by a country-filtered `RANGE` when it is re-enabled; members leaving it are still removed from its table.
- **Why:** No code change or deployment for a new country; the ISO check stops typos from creating tables. Holding instead of dropping means nothing is lost while a country is paused, and the one-country-per-member invariant is never broken.
- **Alternatives:** Reject unknown countries until someone adds them by hand (safer, but a new market silently piles up rejects); drop rows of disabled countries (simpler, but loses data).
- **Consequences:** `REF.COUNTRY` is folded into `CTL.COUNTRY_CONTROL`. Reconciliation becomes received = loaded + rejected + held. The run summary reminds daily about every disabled country so a pause is never forgotten.

## ADR-009 — Short Time Travel per layer, Bronze purge, zero-copy snapshots before big reloads

- **Status:** Accepted (2026-12-05), revised 2026-12-06 for the medallion layers (ADR-013)
- **Context:** At billions of rows a day, Time Travel and Fail-safe storage on tables rewritten daily is a large, invisible cost. Long retention is not needed where data can be rebuilt.
- **Decision:**
  - `BRONZE` is **transient** with 1 day of Time Travel and no Fail-safe. (1–3 days were asked for; Snowflake caps transient tables at 1 day, and 3 days would need a permanent table plus 7 days of Fail-safe, which is not worth it when Bronze can be reloaded from the files.) Bronze rows are purged after `RAW_KEEP_DAYS`; the files in `processed/` are the archive (hot → cool → archive tier).
  - `SILVER` is **permanent** with **7 days**: it holds the member history, which cannot be rebuilt once old files are deleted.
  - `GOLD` is **permanent** with **11 days**, a little longer than Silver because it is what consumers read and restore from. It can also be rebuilt from Silver, so it needs no more.
  - Gold views store nothing.
  - Before every `FULL` or `RANGE` run, `SILVER.MEMBER_HISTORY`, `SILVER.REDEMPTION` and the Gold tables are cloned (zero-copy, permanent clones with no Time Travel) into `SNAP`, registered in `CTL.SNAPSHOT_REGISTRY`, and dropped after `SNAPSHOT_KEEP_DAYS`. `SP_ROLLBACK_RUN` swaps them back instantly.
- **Why:** Recovery for Bronze comes from the files, so paying for its Time Travel and Fail-safe buys nothing. Each member version is stored once in Silver and the current row once in Gold, so the longer windows apply to small, slowly changing data. Clones are metadata-only until the source changes, so a snapshot costs roughly what the reload rewrites, for a few days. `ALTER TABLE ... SWAP WITH` makes rollback a metadata operation.
- **Consequences:** Permanent tables carry a fixed 7-day Fail-safe on every replaced micro-partition, so Silver and Gold write only what changed (ADR-013). Time Travel above 1 day needs Enterprise edition (A-21); on Standard both get 1 day and rollback relies on snapshots.

## ADR-010 — Partition-aware processing, clustering on (COUNTRY_CODE, FEED_DATE), warehouse sized per mode

- **Status:** Accepted (2026-12-05)
- **Context:** The daily run must cost in proportion to the day's volume; backfills and full rebuilds are 10–1000× larger than a daily run.
- **Decision:** Every step filters to the run's `feed_date` folders and dates (and `RUN_ID` / `LAST_RUN_ID`). Large tables (`SILVER.MEMBER_HISTORY`, `SILVER.REJECTS`) are clustered on `(COUNTRY_CODE, FEED_DATE)`; Bronze has no clustering key (load order already groups it); Gold country tables get one only past about 1 TB. `SP_START_RUN` resizes the dedicated `WH_PIPELINE` to the size configured for the mode (e.g. INCREMENTAL M, RANGE L, FULL XL) with `WAIT_FOR_COMPLETION = TRUE`; the finalizer, which always runs, sets it back.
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

## ADR-013 — Medallion layers (Bronze, Silver, Gold) with SCD2 member history in Silver

- **Status:** Accepted (2026-12-06); amended the same day to add the transient staging table `SILVER.STG_MEMBER`
- **Context:** The first design had four stored layers after landing: RAW, a transient staging copy (`STG.MEMBER_PROFILE`), a member master (`CORE.MEMBER_MASTER`) and the country tables. Every member row was stored up to three times, staging was rewritten every day only to be read once, and the master overwrote each member in place, so the history of changes (for example country moves) was lost after the Time Travel window. The goals are the lowest storage and compute cost, reliable data, and both the country tables the business asked for and a usable history.
- **Decision:**
  - **Bronze** = the former RAW: transient, 1 day of Time Travel, data as received.
  - **Silver** merges staging and core into one layer. The cleansing view `SILVER.V_MEMBER_CLEANSED` types and standardises Bronze, derives `Age` and `Stale_Member` and sets the DQ flags; each run writes the result once to **`SILVER.STG_MEMBER`, a transient staging table** that is emptied and refilled every run (no Time Travel, no history). The DQ gate and **one MERGE per run** read it; dedup runs as CTEs inside the MERGE. Redemptions are flattened by the view `SILVER.V_REDEMPTION_FLAT`. The only permanent member table is `SILVER.MEMBER_HISTORY`, an **SCD2** table (`VALID_FROM`, `VALID_TO`, `IS_CURRENT`): each changed member gets its old version closed and a new one inserted, using the union pattern (one row closes, one inserts) and a running maximum so a multi-day range is still one set-based pass. `SILVER.V_MEMBER_CURRENT` (`IS_CURRENT = TRUE`) is the current state. `SILVER.REDEMPTION` and `SILVER.REJECTS` complete the layer. Permanent, 7 days of Time Travel.
  - **Gold** holds the country **tables** (the requirement), loaded from `V_MEMBER_CURRENT` for the members changed by the run only; movers are deleted from their old table in the same transaction. Country **views** over `V_MEMBER_CURRENT` are kept ready as the zero-storage alternative, and `GOLD.V_MEMBER_HISTORY` exposes the full timeline with country moves. `GOLD.VW_MEMBER_REDEMPTIONS` adds the member's country at the transaction date. Permanent, 11 days of Time Travel.
  - The DQ gate runs on the staging table **before** anything is written to Silver, and DQ-6 (one current version per member) is asserted before Gold is published.
- **Why:**
  - **Storage:** each member version is stored once (Silver) and each current row once more (Gold), instead of permanent staging + master + country tables. The staging table holds one run's rows only, is transient (no Time Travel or Fail-safe) and is overwritten in place, so it costs one write of the run's member rows and no retained storage.
  - **Specification fit and one evaluation:** the specification asks for a staging table loaded with `Age` and `Stale_Member`. Writing the run's rows once also means the gate and the MERGE read the same rows and the cleansing logic runs once instead of twice, and it gives one table to inspect when a run needs debugging.
  - **Compute:** Bronze is read once per run (by the staging load), filtered to the run's dates; unchanged members are skipped by `RECORD_HASH`; Gold touches only changed members.
  - **Time Travel churn:** Time Travel and Fail-safe charge for replaced micro-partitions. Only changed members are rewritten, Silver is clustered by (`COUNTRY_CODE`, `FEED_DATE`), and the longer windows sit on the smaller, slowly changing layers.
  - **Reliability:** the history is kept for good, not just for the Time Travel window; Gold can be rebuilt from Silver at any time; consumers never see a half-published day because the gate blocks first.
  - Point-in-time questions (country at transaction time, Q-4) are answered by a join on the validity range, with no extra table.
- **Alternatives:**
  - **Insert-only history** (append every new version, derive the current one with a window function): no partition is ever rewritten, so Time Travel costs almost nothing, but every daily read of the current state pays for the window. Kept as the option if Time Travel churn turns out to dominate.
  - **Gold as views only:** no Gold storage at all, but every consumer query hits the full history table; the business asked for tables.
  - **No staging table** (the gate and the MERGE read the cleansing view directly): saves one write per run, but evaluates the cleansing logic twice, lets the two steps see different rows if Bronze changes between them, and leaves no staging table where the specification asks for one. This was the first version of this ADR.
  - **Permanent staging with history:** a full extra copy of every day's data kept for the Time Travel window; `SILVER.MEMBER_HISTORY`, `SILVER.REJECTS` and Bronze already give that traceability.
  - **Separate CORE master plus history table:** two stored copies of the current state in Silver; the current-row view gives the same result.
- **Consequences:**
  - Bronze is read once per run; the staging table is read twice (gate and MERGE). The cost is one extra write of the run's member rows, on a transient table with no Time Travel.
  - The history is "as the pipeline learned it": a late file with older records does not rewrite the past; `FULL` rebuilds it in business order (A-27).
  - Retention (ADR-009) and the data model (PRD §5) follow these layers; time travel above 1 day needs Enterprise edition (A-21).

## ADR-014 — Data quality framework: one rule catalogue, table statistics with flow balance, and a reject lifecycle

- **Status:** Accepted (2026-12-06)
- **Context:** The specification asks for mandatory-field checks, key-column uniqueness and "checks to catch the kind of data issues visible in the sample data", at billions of records a day. The first design had 30 rules but: column checks covered 5 of the 11 specified columns; rules were planned as Python functions, which cannot run row by row at this volume (NFR-1) and would drift from the SQL; nothing checked that table row counts add up after a publish; `Age` and `Stale_Member` in Gold went out of date for members who send no new record; and rejects had a status column but no owner, schedule or expiry. At a 0.5% reject rate that is about 5 million rejects a day.
- **Decision:**
  - **One rule catalogue.** Each rule is defined once in `config/dq_rules.yaml` (level, stage, severity, reject class, failing SQL predicate), and the column checks come from `config/member_layout.yaml`, the specification's column table. A renderer produces the DuckDB and Snowflake SQL and seeds `CTL.DQ_RULE` and `CTL.COLUMN_SPEC`. Python never evaluates rows.
  - **Five check levels** (file, row, set, cross-feed and cross-layer, run), each with a fixed place in the task DAG and a fixed failure behaviour (PRD §3.10).
  - **New rules** close the gaps found in the sample: DQ-31 (the specification's key column, Name + DOB, under several Member IDs), DQ-32 (DOB format profile per file), DQ-33 (State valid for Country), DQ-34 (JSON `feed_date` matches the file), DQ-35 (no status regression), DQ-37 (transaction not before enrolment). DQ-4 now covers all 11 columns and DQ-6 also checks the history for gaps.
  - **Table statistics and flow balance.** `CTL.TABLE_STATS` records, per run, table and country, the rows before, inserted, updated, deleted and after, plus a profile of the run's rows. DQ-39 (before + inserted − deleted = after) and DQ-36 (each Gold table = the current members of its country) run inside the publish transaction and roll it back on failure. Counts come from DML results and table metadata; the profile reads only the run's rows.
  - **Derived columns stay current.** `CTL.AS_OF` holds the date `Age` and `Stale_Member` are computed against. `V_MEMBER_CURRENT` computes them as of that date, and a daily ageing refresh rewrites Gold rows only where a value flips; DQ-38 asserts nothing is left out of date. `RECORD_HASH` excludes both columns, so ageing never adds a version.
  - **Reject lifecycle.** Each REJECT rule has a class: `AUTO_RETRY` (re-checked every run against current config, expires after 14 days), `CONFIG_FIX` (fixed once per cause, then replayed with `SP_REPROCESS_REJECTS`), `SOURCE_FIX` (sent back in a daily feedback file, closed when a corrected record arrives). Replays go through the normal DQ gate and SCD2 MERGE. Nobody edits rows by hand; ignoring needs a named user and a reason. People act only on exceptions: a rule firing for the first time, a threshold breach, a config change, an overdue reject. Closed and old rejects are archived to Blob as Parquet.
  - **Tests and production share the checks.** A rule-matrix fixture holds one bad row per rule (each must fire exactly once, and never on the clean file); invariants are SQL files run by both pytest and the pipeline; the data generator injects faults at known rates, and the reject counts must match.
- **Why:**
  - One definition means the local tests prove the production checks, and a new rule is a YAML entry plus a fixture row.
  - Received = loaded + rejected + held proves nothing was lost on the way in; flow balance proves nothing was lost or doubled on the way into the tables. Together they explain every number at no extra scan cost.
  - Stored derived values must be refreshed when they depend on the calendar; an incremental publish alone cannot do it.
  - Millions of rejects a day can only be handled by cause, not by row. Classes put each cause with the team that can fix it, and the lifecycle makes every reject end somewhere.
- **Alternatives:**
  - **Great Expectations, Soda or dbt tests** as the rule engine: good libraries, but another runtime to host next to Snowflake Tasks, and most of their checks would run as extra scans after the load rather than inside the one cleansing pass. The YAML catalogue keeps the same idea (declarative rules, results table) inside the warehouse. Worth revisiting if a dbt project is introduced.
  - **Compute Age and Stale_Member at read time** in Gold views instead of storing and refreshing them: no daily rewrite, but every consumer query pays, and the tables would no longer hold the derived columns the business asked for. Kept as the switch if a country table reaches billions of rows (A-30).
  - **Row-level statistics** (per member or per file line): far too large at this volume; aggregates per table and country answer the same questions.
  - **Manual review of rejects** in a UI: does not scale beyond a few thousand rows a day.
- **Consequences:**
  - One more task in the DAG (the ageing refresh) and more work in the finalizer (statistics, feedback file, archive); each step is small.
  - The ageing refresh rewrites rows spread across each Gold table; that is cheap at millions of members (A-30) and is visible in `CTL.STEP_LOG`.
  - The Source System has to accept a feedback file (A-31, Q-25); until it does, `SOURCE_FIX` rejects are only reported in the summary.
  - Retention and thresholds for rejects are placeholders to agree (A-29).


## ADR-015 — Build choices for the local runtime and the Snowflake reference

- **Status:** Accepted (2026-12-06)
- **Context:** Building the core flow raised a few choices the design left open.
- **Decision:**
  - **One config, two dialects, rendered.** The DuckDB SQL (`sql/duckdb/`) and the Snowflake SQL (`sql/snowflake/templates/`) use `{{ }}` placeholders for config values and small dialect macros (`AGE`, `STALE`, `TO_DATE`, `FIT`, `ORDER_KEY`). Each business rule (completed years, the 90-day threshold, per-column date formats, lengths) is therefore written once per dialect. The Snowflake files are generated and committed; a test fails if they drift from their templates or from `config/`.
  - **Bronze shape per engine.** Locally a Python reader splits each line and maps it by header name (it stands in for `COPY INTO`). In Snowflake, Bronze keeps the raw line and `V_MEMBER_CLEANSED` maps fields by header name with `CTL.COLUMN_SPEC.HEADER_ALIASES`, so `COPY INTO` never fails on content.
  - **Excel member ids.** The Excel sheets number their rows 1, 2, 3 and carry no member id, so the adapter derives a stable 6-digit id (leading `9`) from the Member Name, the specification's key column. This is what makes Mike, present in USA.xlsx and AUS.xlsx, one member who moved. Production files carry real Member IDs (A-1).
  - **Country at transaction time.** In `VW_MEMBER_REDEMPTIONS`, a member's first version also covers transactions dated before the member first arrived, so a redemption that predates the first profile still gets a country.
  - **One local transaction for Silver and Gold.** Locally the SCD2 MERGE, the redemption MERGE, the Gold publish, the ageing refresh, the statistics and the invariants run in one DuckDB transaction; any failure leaves Silver and Gold as they were. Snowflake keeps them as separate tasks with the publish transaction as designed (§3.1).
  - **Change hash per engine.** `RECORD_HASH` is MD5 in DuckDB and SHA-256 in Snowflake. Each engine compares only its own hashes.
- **Consequences:** The Snowflake files have not been executed against an account; what is untested is listed in `sql/snowflake/README.md`. The derived Excel ids are a property of the sample adapter only.
