# PRD — SkyPoints Member Data Pipeline

> Product/Technical Requirements Document. Written so that Claude Code (or any engineer) can build the solution from it, step by step, test-first.
> Business context: [BRD.md](BRD.md). Ambiguities and decisions: [QUESTIONS.md](QUESTIONS.md). Source: `docs/source/assignment.txt`.

---

## 0. How to use this document (for Claude Code)

1. Read §1–§6 for what to build. Build in the order of §11 (milestones), **one milestone = one or more small commits**.
2. Work **TDD**: write the failing test from the acceptance criteria (AC) first, then the code, then refactor.
3. Every requirement has an ID (`FR-x`, `DQ-x`, `NFR-x`). Reference IDs in test names and commit messages, e.g. `test_fr6_member_moved_country_latest_wins`.
4. When this PRD is silent or ambiguous, follow the **Assumptions** in §12 / QUESTIONS.md and do not invent new rules. If you must, add the decision to `docs/DECISIONS.md`.
5. Do not hardcode country lists, column positions or dates in logic. Put them in config / reference tables.

---

## 1. Goal

Build an **ELT pipeline** that ingests two daily feeds (pipe-delimited member profiles and a JSON redemption feed), validates and standardises them, derives `Age` and `Stale_Member`, routes each member to **exactly one country table** using **latest record wins**, and flattens redemptions into a joinable table. It must be designed for **billions of rows/day** and runnable **locally for a live demo**.

## 2. Solution approach (recommended)

**Two execution targets, one set of logic:**

| Target | Purpose | Engine |
|---|---|---|
| Local / demo / tests | Live demo on a laptop, fast pytest suite | **DuckDB** (embedded, columnar, out-of-core, reads CSV/JSON/Parquet natively) |
| Production (reference) | The scale story the interviewer asked for | **Snowflake** (Azure Blob external stage + daily batch COPY INTO, VARIANT + LATERAL FLATTEN, MERGE, clustering) |

- SQL is the primary transformation language (set-based, scales on the warehouse). Python orchestrates, parses config, runs validations and the CLI.
- Snowflake DDL/DML lives in `sql/snowflake/` as a deliverable. DuckDB equivalents in `sql/duckdb/` are what tests execute. Keep the two dialects as close as possible and note differences in comments.
- Medallion-style layers: `RAW` (landing, as received) → `STAGING` (typed, standardised, derived, validated) → `CORE` (member master, latest-wins) → `COUNTRY` tables, plus `REJECTS` and `AUDIT`.

Why not Spark: the assignment names Snowflake; Snowflake scales compute elastically and does the heavy lifting in SQL. Spark is mentioned in the README as an alternative for pre-processing if files ever arrive in a shape Snowflake can't COPY. (ADR-001 in `docs/DECISIONS.md`.)

**Ingestion is a daily batch `COPY INTO`** (ADR-003): a Snowflake Tasks DAG (ADR-005) starts one run per `feed_date` once the day's files are in the stage. Snowpipe auto-ingest is a documented fallback, used only if files arrive continuously and must be loaded within minutes. Only the landing step changes in that case; RAW onwards is identical.

**Landing is Azure Blob Storage (ADLS Gen2)** (ADR-004). The assignment does not say where files live; this is our assumption (A-19). Layout:

```
skypoints-landing (container)
├── members/feed_date=YYYYMMDD/members_YYYYMMDD_HHMMSSTT.txt.gz
├── redemptions/feed_date=YYYYMMDD/redemptions_YYYYMMDD_HHMMSSTT.json.gz
└── processed/<feed>/feed_date=YYYYMMDD/   (moved after a successful run; lifecycle → cool tier → delete)
```

Snowflake access, no secrets in SQL:

```sql
CREATE STORAGE INTEGRATION AZ_LANDING_INT TYPE = EXTERNAL_STAGE STORAGE_PROVIDER = 'AZURE'
  ENABLED = TRUE AZURE_TENANT_ID = '<tenant-id>'
  STORAGE_ALLOWED_LOCATIONS = ('azure://<account>.blob.core.windows.net/skypoints-landing/');
CREATE STAGE RAW.LANDING URL = 'azure://<account>.blob.core.windows.net/skypoints-landing/'
  STORAGE_INTEGRATION = AZ_LANDING_INT;
CREATE FILE FORMAT RAW.FF_MEMBERS TYPE = CSV FIELD_DELIMITER = '|' SKIP_HEADER = 0 COMPRESSION = AUTO;
CREATE FILE FORMAT RAW.FF_REDEMPTIONS TYPE = JSON STRIP_OUTER_ARRAY = TRUE COMPRESSION = AUTO;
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
            │      Snowflake STORAGE INTEGRATION + EXTERNAL STAGE @landing (ADR-004)
            │      Snowflake Tasks root (CRON) → batch COPY INTO per feed_date (prod) | DuckDB read_csv/read_json (local)
            │      (fallback: Snowpipe auto-ingest, ADR-003)
            ▼
 [2] RAW layer      RAW.MEMBER_PROFILE_RAW (all VARCHAR + lineage)
                    RAW.REDEMPTION_RAW     (VARIANT + lineage)
            │      file-level audit: AUDIT.LOAD_LOG (skip already-loaded files → idempotent)
            ▼
 [3] STAGING        STG.MEMBER_PROFILE  (typed, standardised, Age, Stale_Member, dq flags)
                    STG.REDEMPTION      (flattened: 1 row per txn)
            │      validations → REJECTS.MEMBER_PROFILE_REJECTS / REJECTS.REDEMPTION_REJECTS
            │                    AUDIT.DQ_RESULTS (per-rule counts per run)
            ▼
 [4] CORE           CORE.MEMBER_MASTER  (one row per member, latest wins, MERGE incremental)
                    CORE.REDEMPTION     (dedup by txn_id, latest status wins, MERGE)
            ▼
 [5] COUNTRY        COUNTRY.TABLE_INDIA, COUNTRY.TABLE_USA, ...  (generated from REF.COUNTRY)
                    + COUNTRY.TABLE_UNKNOWN is NOT created; unknown countries go to REJECTS (quarantine)
            ▼
 [6] Consumption    VW_MEMBER_REDEMPTIONS (redemptions ⨝ member master)
```

Orchestration (production): **Snowflake Tasks** (ADR-005), one run per `feed_date`. Locally, the Python CLI runs the same steps in order.

#### 3.1 Snowflake Tasks DAG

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

Deliverable: `sql/snowflake/90_tasks.sql` (tasks, `SP_START_RUN`, `SP_RERUN`, `AUDIT.RUN_CONTROL`). Tasks are created **suspended**; `ALTER TASK ... RESUME` is a deployment step (children first, root last).

## 4. Inputs

### 4.1 Member profile flat file

- Delimiter `|`. Each line **starts** with a delimiter (`|H|...`, `|D|...`), so the first split field is empty; ignore it.
- Record type in field 1: `H` = header (column names), `D` = detail. Any other type → reject the line (`DQ-11`).
- No trailer record in the spec (see Q-list). If a `T` trailer with a count is present, validate it (`DQ-12`).
- File name: `members_<YYYYMMDD>_<HHMMSSTT>.txt` (assumed; see QUESTIONS.md). `YYYYMMDD` is the **feed business date**; `HHMMSSTT` = hours, minutes, seconds, hundredths.

Header (from the spec, 10 fields): `Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active`

Column spec (from the assignment; note the conflicts marked ⚠):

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

**Parsing rule:** map columns **by header name, not by position**, so a file with or without `Post_Code` both parse. Unknown extra columns are kept in RAW and ignored downstream. A missing mandatory column fails the whole file (`DQ-13`).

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

Not referenced in the PDF. Treated as **extra per-country test fixtures** that exercise edge cases (A-12). They have different layouts:

| File | Columns | Issues |
|---|---|---|
| AUS | Unique ID, Member Name, Tier Type, Date of Birth, Date of Enrollment, Date of Flight | DOB = literal string `NULL`; Enrollment = `2021-13-13` (invalid month) |
| IND | ID, Name, DOB, TierCode, EnrollmentDate, Individual or Corporate, Flight Date | Extra column `Individual or Corporate` (I/C) not in spec |
| USA | ID, Name, TierCode, EnrollmentDate, FlightDate | Dates as integers `MMDDYYYY` with leading zero lost (`1052022` = 01/05/2022) |
| All | IDs are 1,2,3 per file (local row numbers, not member IDs); no Country column (country implied by file name) | `Mike` appears in AUS (flight 2022-08-01) and USA (flight 2021-12-30) → moved-country test case |

The build should include a small **adapter** (`ingest/excel_adapter.py`) that maps these into the standard profile layout (country from filename), so they can be used as demo inputs. Excel is **not** a production input format.

## 5. Data model (target DDL — Snowflake reference)

Every table carries lineage columns: `LOAD_ID`, `SOURCE_FILE`, `SOURCE_LINE_NO`, `FEED_DATE`, `LOADED_AT`.

### 5.1 RAW (landing — never reject, store as received)
```sql
CREATE TABLE RAW.MEMBER_PROFILE_RAW (
  LOAD_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  RECORD_TYPE STRING, RAW_LINE STRING,           -- the original line, for audit/replay
  MEMBER_NAME STRING, MEMBER_ID STRING, ENROLLMENT_DATE STRING, LAST_FLIGHT_DATE STRING,
  TIER_CODE STRING, AGENT_NAME STRING, STATE STRING, COUNTRY STRING, POST_CODE STRING,
  DOB STRING, IS_ACTIVE STRING,
  LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (FEED_DATE);

CREATE TABLE RAW.REDEMPTION_RAW (
  LOAD_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  PAYLOAD VARIANT, LOADED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (FEED_DATE);
```
All-string RAW is deliberate: a bad date must not fail the COPY of a billion-row file.

### 5.2 STAGING
```sql
CREATE TABLE STG.MEMBER_PROFILE (
  LOAD_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  MEMBER_ID VARCHAR(18) NOT NULL, MEMBER_NAME VARCHAR(255) NOT NULL,
  ENROLLMENT_DATE DATE NOT NULL, LAST_FLIGHT_DATE DATE,
  TIER_CODE VARCHAR(5), AGENT_NAME VARCHAR(255), STATE VARCHAR(5),
  COUNTRY_RAW VARCHAR(5), COUNTRY_CODE CHAR(3),      -- standardised ISO-3166 alpha-3
  POST_CODE VARCHAR(10),                              -- string, not INT (A-5)
  DOB DATE, IS_ACTIVE CHAR(1),
  AGE NUMBER(3),                                      -- derived FR-4
  STALE_MEMBER CHAR(1),                               -- derived FR-5 ('Y'/'N')
  DAYS_SINCE_LAST_FLIGHT NUMBER,                      -- derived, helps explain STALE
  DQ_WARNINGS ARRAY,                                  -- non-blocking issues
  RECORD_HASH STRING                                  -- for change detection
) CLUSTER BY (FEED_DATE, COUNTRY_CODE);

CREATE TABLE STG.REDEMPTION (
  LOAD_ID STRING, SOURCE_FILE STRING, FEED_DATE DATE,
  MEMBER_ID VARCHAR(18), TXN_ID VARCHAR(50), TXN_DATE DATE,
  PARTNER VARCHAR(100), MILES_REDEEMED NUMBER(12,0), STATUS VARCHAR(20)
) CLUSTER BY (FEED_DATE);
```

### 5.3 REJECTS, AUDIT, REF
```sql
CREATE TABLE REJECTS.MEMBER_PROFILE_REJECTS (
  LOAD_ID STRING, SOURCE_FILE STRING, SOURCE_LINE_NO NUMBER, FEED_DATE DATE,
  RAW_LINE STRING, RULE_ID STRING, REASON STRING, REJECTED_AT TIMESTAMP_NTZ);
CREATE TABLE REJECTS.REDEMPTION_REJECTS (LOAD_ID STRING, SOURCE_FILE STRING, FEED_DATE DATE,
  PAYLOAD VARIANT, RULE_ID STRING, REASON STRING, REJECTED_AT TIMESTAMP_NTZ);

CREATE TABLE AUDIT.LOAD_LOG (LOAD_ID STRING, SOURCE_FILE STRING, FILE_CHECKSUM STRING,
  FEED_DATE DATE, FEED_TYPE STRING, STATUS STRING,  -- STARTED/SUCCEEDED/FAILED/SKIPPED
  ROWS_RECEIVED NUMBER, ROWS_LOADED NUMBER, ROWS_REJECTED NUMBER,
  STARTED_AT TIMESTAMP_NTZ, FINISHED_AT TIMESTAMP_NTZ);
CREATE TABLE AUDIT.DQ_RESULTS (LOAD_ID STRING, RULE_ID STRING, SEVERITY STRING,
  FAILED_ROWS NUMBER, CHECKED_ROWS NUMBER, RUN_AT TIMESTAMP_NTZ);

CREATE TABLE REF.COUNTRY (           -- seed data, drives routing and table generation
  COUNTRY_CODE CHAR(3) PRIMARY KEY,  -- ISO alpha-3: IND, USA, PHL, CAN, AUS
  COUNTRY_NAME STRING,               -- India, United States, ...
  TARGET_TABLE STRING,               -- TABLE_INDIA, TABLE_USA, ...
  ALIASES ARRAY);                    -- ['IN','IND','INDIA'], ['PHIL','PH','PHL'], ['AU','AUS'] ...
CREATE TABLE REF.TIER (TIER_CODE STRING PRIMARY KEY, TIER_NAME STRING); -- GLD, SLV, PLT
```

### 5.4 CORE and COUNTRY
```sql
CREATE TABLE CORE.MEMBER_MASTER (        -- exactly one row per MEMBER_ID
  MEMBER_ID VARCHAR(18) PRIMARY KEY, MEMBER_NAME VARCHAR(255),
  ENROLLMENT_DATE DATE, LAST_FLIGHT_DATE DATE, TIER_CODE VARCHAR(5), AGENT_NAME VARCHAR(255),
  STATE VARCHAR(5), COUNTRY_CODE CHAR(3), POST_CODE VARCHAR(10), DOB DATE, IS_ACTIVE CHAR(1),
  AGE NUMBER(3), STALE_MEMBER CHAR(1),
  PREVIOUS_COUNTRY_CODE CHAR(3),          -- set when a member moves
  RECORD_HASH STRING, SOURCE_FILE STRING, FEED_DATE DATE, UPDATED_AT TIMESTAMP_NTZ
) CLUSTER BY (COUNTRY_CODE);

-- Generated for every row in REF.COUNTRY (never hand-written per country):
CREATE TABLE COUNTRY.TABLE_INDIA LIKE CORE.MEMBER_MASTER;   -- same columns

CREATE TABLE CORE.REDEMPTION (TXN_ID VARCHAR(50) PRIMARY KEY, MEMBER_ID VARCHAR(18),
  TXN_DATE DATE, PARTNER VARCHAR(100), MILES_REDEEMED NUMBER(12,0), STATUS VARCHAR(20),
  FEED_DATE DATE, UPDATED_AT TIMESTAMP_NTZ) CLUSTER BY (TXN_DATE);
```
Snowflake does not enforce PK/UNIQUE; uniqueness is guaranteed by the MERGE logic and checked by `DQ-6`.

## 6. Functional requirements

### FR-1 Ingest member file to RAW
- Parse by header names; store every line (H, D, others) with lineage. Never reject at this layer.
- Production: one batch `COPY INTO RAW.MEMBER_PROFILE_RAW FROM @RAW.LANDING/members/feed_date=YYYYMMDD/` per run, executed by task `T_LOAD_MEMBERS` (ADR-003, ADR-005). COPY INTO's own load history also skips files already loaded in the last 64 days.
- Skip a file already in `AUDIT.LOAD_LOG` with status `SUCCEEDED` and the same checksum (idempotency).
- **AC:** Given the 5-row sample file, When ingested, Then RAW has 5 `D` rows + 1 `H` row, each with `SOURCE_LINE_NO`. Re-ingesting the same file adds 0 rows and logs `SKIPPED`.

### FR-2 Ingest JSON feed to RAW
- One RAW row per member object (VARIANT). Malformed JSON lines go to `REDEMPTION_REJECTS` with `DQ-20`; the rest of the file still loads.
- **AC:** Given the sample JSON, Then RAW has 1 row; Given an NDJSON file with 1 malformed line out of 3, Then 2 RAW rows and 1 reject.

### FR-3 Standardise and type into STAGING
- Trim whitespace; empty string and literal `NULL`/`null` → SQL NULL.
- Dates: `YYYYMMDD` for Enrollment/Last Flight; DOB `MMDDYYYY`, left-padding to 8 digits if 7 (`3051985` → `03051985`). Use `TRY_TO_DATE`; an unparsable date becomes NULL + a DQ outcome (see §7).
- Country: map `COUNTRY_RAW` (upper-cased) through `REF.COUNTRY.ALIASES` → `COUNTRY_CODE` (`AU`→`AUS`, `PHIL`→`PHL`, `IND`→`IND`).
- Member ID: keep as string, trimmed. Do **not** cast to number.
- **AC:** `|D|Mateo|...|PHIL|...` → `COUNTRY_CODE='PHL'`; `|D|Jacob|...|AU|...` → `'AUS'`; DOB `03051985` → `1985-03-05`.

### FR-4 Derive Age
- `AGE = DATEDIFF(year, DOB, FEED_DATE)` minus 1 if the birthday hasn't occurred yet in that year (completed years). NULL if DOB is NULL.
- Reference date is the **feed business date**, not `CURRENT_DATE` (reproducible re-runs). Configurable `--as-of-date` for the demo.
- **AC:** DOB 1985-03-05, feed date 2024-03-04 → 38; feed date 2024-03-05 → 39. DOB NULL → AGE NULL.

### FR-5 Derive Stale_Member
- `DAYS_SINCE_LAST_FLIGHT = FEED_DATE - LAST_FLIGHT_DATE`. `STALE_MEMBER = 'Y'` if `> 90`, `'N'` if `<= 90`.
- Last Flight Date NULL → `STALE_MEMBER = 'Y'` (never flown counts as inactive; A-8) and a DQ warning.
- **AC:** 90 days → `N`; 91 days → `Y`; sample row with flight 2012-10-13 → `Y`.

### FR-6 Latest record wins → CORE.MEMBER_MASTER
- Candidate set = valid staging rows of this run ∪ current master row.
- Ordering per `MEMBER_ID` (A-2): `LAST_FLIGHT_DATE DESC NULLS LAST, FEED_DATE DESC, SOURCE_LINE_NO DESC`. Rank 1 wins.
- In-file duplicates are resolved by the same ordering (`QUALIFY ROW_NUMBER() ... = 1`).
- `MERGE` into master: insert new members; update only if the winner is newer than the master row **and** `RECORD_HASH` differs. Set `PREVIOUS_COUNTRY_CODE` when country changes.
- **AC:** Member 223457 in USA on day 1 and in IND (later flight date) on day 2 → master has 1 row, `COUNTRY_CODE='IND'`, `PREVIOUS_COUNTRY_CODE='USA'`. A day-3 file with an *older* flight date for the same member in CAN does not change the master.

### FR-7 Route to country tables
- Country tables are generated from `REF.COUNTRY` (Python renders DDL from a Jinja/string template; or one Snowflake stored procedure loops over REF.COUNTRY).
- For members changed in this run: `DELETE` from every country table where `MEMBER_ID` in changed set and `COUNTRY_CODE` ≠ new country; `MERGE` into the new country's table.
- Invariant: a member exists in **at most one** country table, and the country tables together equal `MEMBER_MASTER` minus members with unknown country.
- **AC:** After the AC of FR-6, `TABLE_USA` has no 223457 and `TABLE_INDIA` has it. `SELECT member_id FROM (UNION ALL of all country tables) GROUP BY 1 HAVING COUNT(*)>1` returns 0 rows.
- Alternative (documented, ADR-002): country tables as **views** over `MEMBER_MASTER` clustered by `COUNTRY_CODE`, which makes the invariant structural and saves storage. Default build = physical tables, because the assignment asks for tables.

### FR-8 Flatten redemptions
- Snowflake: `SELECT r.PAYLOAD:member_id::STRING, f.value:txn_id::STRING, ... FROM RAW.REDEMPTION_RAW r, LATERAL FLATTEN(input => r.PAYLOAD:redemptions) f`. DuckDB: `UNNEST`.
- Member object with empty/missing `redemptions` → 0 rows, not an error.
- `CORE.REDEMPTION` MERGE on `TXN_ID`; latest `FEED_DATE` wins (status updates).
- **AC:** Sample JSON → 2 rows; RX10092 PENDING on day 1 and COMPLETED on day 2 → 1 row with `COMPLETED`.

### FR-9 Join redemptions to members
- `VW_MEMBER_REDEMPTIONS`: `CORE.REDEMPTION r LEFT JOIN CORE.MEMBER_MASTER m ON r.MEMBER_ID = m.MEMBER_ID`, exposing country, tier, `IS_ORPHAN = (m.MEMBER_ID IS NULL)`.
- Join is on the **master** (current country), not on a country table, so a member who moved is attributed correctly with one join. If point-in-time country is needed, see Q-list (SCD2 option).
- **AC:** Redemption for 223457 shows the member's current country and tier; a redemption for unknown member 999999 shows `IS_ORPHAN = TRUE`.

### FR-10 Run summary
- At the end of each run print and persist: rows received / loaded / rejected per feed, rejects by rule, members moved, rows per country table.
- **AC:** received = loaded + rejected for every file (BO-3).

### FR-11 CLI for demo
- `skypoints run --members <file> --redemptions <file> --feed-date YYYYMMDD [--db path.duckdb]`
- `skypoints report` prints the run summary and per-country counts.
- `skypoints reset` drops the local DB (demo only).

## 7. Data validations

Severity: **REJECT** = row excluded from STG/CORE and written to REJECTS; **WARN** = row loaded, issue recorded in `DQ_WARNINGS` and `AUDIT.DQ_RESULTS`; **FAIL_FILE** = whole file rejected, run stops.

| ID | Check | Severity | Triggered by sample? |
|---|---|---|---|
| DQ-1 | Member Name not null/blank | REJECT | |
| DQ-2 | Member ID not null/blank | REJECT | |
| DQ-3 | Enrollment Date not null and valid `YYYYMMDD` | REJECT | AUS `2021-13-13` |
| DQ-4 | Field length ≤ spec (Name 255, ID 18, Tier 5, State 5, Country 5) | REJECT | |
| DQ-5 | Member ID is digits only and length within expected range (configurable, default 6) | WARN | `22345`, `2256` |
| DQ-6 | Key uniqueness: one row per `MEMBER_ID` in master and in each country table (post-load assertion) | FAIL run | |
| DQ-7 | Duplicate `MEMBER_ID` within the same file (resolved by latest-wins, but counted) | WARN | |
| DQ-8 | Same `MEMBER_ID` with different `MEMBER_NAME` across records | WARN | |
| DQ-9 | Country maps to a known ISO code via REF.COUNTRY | REJECT→quarantine | `PHIL`, `AU` map via alias; unknown codes rejected |
| DQ-10 | Optional dates (Last Flight, DOB) parse if present | WARN (set NULL) | AUS DOB `NULL` |
| DQ-11 | Record type ∈ {H, D, T} | REJECT line | |
| DQ-12 | Exactly one header, first line; trailer count = detail count if trailer exists | FAIL_FILE | |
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
| DQ-24 | Redemption `member_id` exists in master (orphan check) | WARN | |
| DQ-25 | Reconciliation: received = loaded + rejected per file | FAIL run | |
| DQ-26 | Optional non-mandatory columns preserved: STG null-rate per column vs RAW (catches the Agent_Name loss seen in the staging sample) | WARN | Agent_Name blank in 4/5 staging rows |

Rules live in code as small, individually tested functions or SQL snippets registered in one place (`dq/rules.py`), each with `rule_id`, `severity`, `description`.

## 8. Non-functional requirements

| ID | Requirement | How |
|---|---|---|
| NFR-1 Scale | Billions of rows/day | Daily batch `COPY INTO` (pattern-matched to the day's `feed_date` path, `ON_ERROR = CONTINUE` into RAW strings) from many compressed files (100–250 MB each) in parallel; set-based SQL only, no row-by-row Python in prod; clustering by `FEED_DATE`/`COUNTRY_CODE`; warehouse sized per run; multi-cluster for concurrency |
| NFR-2 Incremental | Cost ∝ daily volume | Only the day's RAW partition is processed; MERGE touches only changed members (`RECORD_HASH`); no full rebuilds |
| NFR-3 Idempotent | Safe re-runs | File checksum in LOAD_LOG; MERGE (not INSERT) into CORE; per-run `LOAD_ID`; deterministic `as_of` = feed date |
| NFR-4 Observability | Explain every number | LOAD_LOG, DQ_RESULTS, run summary, structured logs (JSON) |
| NFR-5 Security | PII protected | Role-based access per country schema; masking policy on DOB/name for non-privileged roles (documented) |
| NFR-6 Quality | Production-grade code | Python 3.11+, type hints, `ruff` lint+format, `pytest` with ≥ 90% line coverage on `src/`, small pure functions, no hardcoded country names |
| NFR-7 Config | No code change for a new country | Add a row to `config/countries.yaml` / `REF.COUNTRY` → table auto-created next run |
| NFR-8 Local demo | Runs in < 1 min on a laptop | DuckDB file DB; `make demo` |
| NFR-9 Perf test | Prove the scale story locally | `scripts/generate_data.py --rows 10_000_000` and a timed run reported in README |

## 9. Repository structure (to be built)

```
skypoints-pipeline/
├── README.md  CLAUDE.md  pyproject.toml  Makefile
├── docs/  BRD.md  PRD.md  QUESTIONS.md  DECISIONS.md  source/assignment.pdf
├── config/ countries.yaml  tiers.yaml  pipeline.yaml
├── sql/
│   ├── snowflake/  00_schemas.sql 01_raw.sql 02_staging.sql 03_rejects_audit_ref.sql
│   │               04_core.sql 05_country_tables.sql.j2 10_load_raw.sql 20_stage.sql
│   │               30_dq.sql 40_merge_master.sql 50_route_country.sql 60_redemptions.sql 70_views.sql 90_tasks.sql
│   └── duckdb/     (same names, DuckDB dialect, executed by tests and demo)
├── src/skypoints/
│   ├── cli.py  config.py  pipeline.py (orchestrates steps)
│   ├── ingest/ flat_file.py  json_feed.py  excel_adapter.py
│   ├── transform/ standardise.py  derive.py  latest_wins.py  route.py
│   ├── dq/ rules.py  runner.py
│   └── db.py (thin engine wrapper: DuckDB now, Snowflake connector pluggable)
├── tests/
│   ├── unit/ (pure functions: date parsing, age, stale, country mapping, each DQ rule)
│   ├── integration/ (end-to-end on DuckDB with fixtures)
│   └── fixtures/ members_sample.txt  redemptions_sample.json  day2_moves.txt  bad_rows.txt ...
├── data/sample/ (demo inputs incl. converted Excel samples)
└── scripts/ generate_data.py  convert_excel.py
```

## 10. Test plan (TDD)

- **Unit** (fast, no DB): date parsing incl. 7-digit DOB, age on/around birthday, stale at 90/91 days and NULL, country alias mapping, ID checks, each DQ rule true/false case.
- **Integration** (DuckDB in-memory): sample file → expected rows per country table; two-day move scenario; re-run idempotency; JSON flatten + status update; orphan redemptions; reconciliation.
- **Golden test**: the exact sample in the assignment → expected `TABLE_USA`, `TABLE_INDIA`, `TABLE_PHILIPPINES`, `TABLE_CANADA`, `TABLE_AUSTRALIA` contents and DQ warnings (IDs `22345`, `2256`).
- **Excel fixtures**: AUS/IND/USA via adapter → `Mike` ends in AUS only (latest flight 2022-08-01); Jonnathan rejected (DQ-3); AUS Mike DOB NULL → AGE NULL.
- **Property-style**: random valid rows never land in more than one country table.
- Test names reference requirement IDs. CI command: `make test` (ruff + pytest + coverage).

## 11. Milestones (= commit plan, small incremental commits)

1. Scaffold: pyproject, ruff, pytest, Makefile, CLAUDE.md, empty CLI. *(commit)*
2. Reference config: countries + aliases, tiers; tests for mapping. *(commit)*
3. Flat-file parser to RAW (header-driven, lineage, record types) — FR-1, DQ-11..14. *(commit per rule group)*
4. Standardisation + typing — FR-3, DQ-1..5, DQ-10. *(commits)*
5. Derived columns — FR-4, FR-5. *(commit)*
6. Remaining DQ rules + rejects + DQ_RESULTS — §7. *(commits)*
7. Latest-wins MERGE into master — FR-6. *(commit)*
8. Country table generation + routing — FR-7, DQ-6. *(commit)*
9. JSON ingest + flatten + redemption MERGE — FR-2, FR-8, DQ-20..24. *(commits)*
10. Join view + run summary + reconciliation — FR-9, FR-10, DQ-25. *(commit)*
11. Snowflake SQL deliverables mirrored from DuckDB SQL. *(commit)*
12. CLI demo, Excel adapter, data generator, perf numbers, README polish. *(commits)*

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
| A-13 | Country table name = `TABLE_<COUNTRY_NAME>` upper case (`TABLE_INDIA`), driven by REF.COUNTRY. |
