# Architecture Decision Records

Short records of the design decisions, so the reasoning is visible in the interview. Status is one of Proposed, Accepted, Superseded.

---

## ADR-001 — Snowflake for production, DuckDB for local tests and demo

- **Status:** Accepted
- **Context:** The assignment names Snowflake for the DDL. Tests and the live demo must run on a laptop without a cloud account.
- **Decision:** Write the production SQL for Snowflake (`sql/snowflake/`). Run the same logic on DuckDB (`sql/duckdb/`) for tests and the demo.
- **Consequences:** Two SQL dialects to keep in step (differences are commented). Spark is not used; it stays an option only for pre-processing files Snowflake can't load directly.

## ADR-002 — Country tables as physical tables (views as the alternative)

- **Status:** Proposed
- **Context:** The assignment asks for country tables (`Table_India`, ...). A member must be in exactly one.
- **Decision:** Physical tables generated from `REF.COUNTRY`, refreshed incrementally from `CORE.MEMBER_MASTER`; a moved member is deleted from the old country table.
- **Alternative:** Secure views over `MEMBER_MASTER` filtered by country. Guarantees one country per member by construction and stores no copies.
- **Consequences:** Tables need the delete-from-old-country step and the DQ-6 uniqueness check.

## ADR-003 — Daily batch COPY INTO for ingestion; Snowpipe as fallback

- **Status:** Accepted (2026-12-05)
- **Context:** The source system delivers "two feeds every day" (member flat file and redemption JSON). The `HHMMSSTT` in the file name is the only hint that a day may have several files. Volume is billions of rows per day. Nothing in the assignment asks for near-real-time data.
- **Decision:** A Snowflake Tasks DAG (ADR-005) starts **one run per `feed_date`** once the day's files are in the stage. The run executes a **batch `COPY INTO`** for each feed, scoped to that day's path (e.g. `@landing/members/feed_date=YYYYMMDD/`), then the rest of the pipeline (STG → DQ gate → CORE → country tables).
- **Why:**
  - Matches the daily delivery in the assignment.
  - One run = one `LOAD_ID` = one reconciliation (received = loaded + rejected), which makes the DQ gate and re-runs simple.
  - COPY INTO loads many compressed files in parallel on a warehouse sized for the batch, then the warehouse suspends: predictable cost.
  - COPY INTO keeps 64 days of load history and skips files already loaded; together with `AUDIT.LOAD_LOG` checksums this gives idempotent re-runs.
  - Easy to demo and to backfill (re-run any `feed_date`).
- **Fallback — Snowpipe auto-ingest:** switch if the interviewer says files arrive throughout the day and must be queryable within minutes. Azure Event Grid notifications (via a Snowflake notification integration) trigger Snowpipe, which loads each file into the same RAW tables as it lands. The downstream steps then run on a schedule or via Streams + Tasks over newly arrived RAW rows. **Only the landing step changes; RAW onwards is identical.**
- **Open point:** how the root task knows the day's files are complete (a `_SUCCESS`/control file, an expected file count, or a fixed cut-off time). Asked in QUESTIONS.md Q-14/Q-16.

## ADR-004 — Azure Blob Storage landing zone, read by Snowflake through an external stage

- **Status:** Accepted (2026-12-05)
- **Context:** The assignment says the Source System "gives us two feeds every day" but never says where the files are put or which cloud is used.
- **Decision:** The Source System drops both feeds into **Azure Blob Storage (ADLS Gen2)**, container `skypoints-landing`, partitioned as `members/feed_date=YYYYMMDD/` and `redemptions/feed_date=YYYYMMDD/`. Snowflake (account in the same Azure region) reads them through a **storage integration** and an **external stage** `RAW.LANDING`; the batch `COPY INTO` of ADR-003 reads from that stage.
- **Why:**
  - Files go straight from storage into Snowflake: no server of ours in the data path, no size limit beyond Snowflake's.
  - The storage integration uses an Azure service principal with RBAC, so no keys or SAS tokens appear in SQL or code.
  - Partitioning by `feed_date` lets each run's COPY read only that day's path, and makes backfills a path change.
  - Same region avoids egress cost and latency.
  - Blob lifecycle rules handle retention: after a successful run files move to `processed/`, go to the cool tier, then are deleted after the agreed retention.
- **Alternatives:** AWS S3 or GCS work the same way (only the stage URL and integration change). Snowflake internal stage (`PUT`) was rejected: it needs a client to upload billions of rows a day and couples the source to Snowflake.
- **Local demo:** DuckDB reads `data/landing/` with the same folder layout, so only the base path differs.
- **Snowpipe fallback (ADR-003):** would use Azure Event Grid → storage queue → Snowflake notification integration.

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
- **Consequences:** Pipeline SQL must be deployable as stored procedures; tasks are created suspended and resumed as a deployment step. The local demo uses the Python CLI to run the same steps in order.
