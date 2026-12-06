# Assumptions, Gray Areas and Open Questions

> Everything the interface specification leaves unclear, in one place. §4 is the list of open questions for the business and Source System owners.
> The build follows the **Assumptions** below until an answer changes them. When an answer comes back, update the assumption, the PRD row it references, and the tests.

---

## 1. Assumptions

| ID | Assumption | Why | Impact if wrong |
|---|---|---|---|
| A-1 | **Member ID is the business key**, not Member Name. | Names are not unique (two different `Mike`s in USA.xlsx and AUS.xlsx; millions of members will share names). Redemption JSON joins on `member_id`. | Switch the key in latest-wins + DQ-6 (one config value). |
| A-2 | **"Latest record" = latest Last Flight Date**, tie-break by feed date, then line number. | Last Flight Date is the only activity timestamp in the record; it matches the "moved country" Excel case (Mike's latest flight is in AUS). | If "latest" means the newest file / extract timestamp, swap the ORDER BY. |
| A-3 | **DOB is `MMDDYYYY`**, while other dates are `YYYYMMDD`. A 7-digit DOB has lost its leading zero. | Sample `03051985` with US-style dates in USA.xlsx (`6152022` = 06/15/2022). | If `DDMMYYYY`, ages shift for many members; format is a config value. |
| A-4 | **Post Code is optional and may be absent** from the file. Columns are mapped by header name. | Spec lists it (pos 9) but the header and every sample row omit it. | None; header-driven parsing handles both. |
| A-5 | **Post Code stored as VARCHAR**, not INT. | INT drops leading zeros (US `02134`), can't hold Canada `M5V 3L9` or UK codes; India has 6 digits but spec says length 5. | None functionally; safer superset. |
| A-6 | **Country is required for routing**, though spec marks it not mandatory. Missing or non-ISO → quarantine (`SILVER.REJECTS`), not a country table. A valid ISO code not yet configured is onboarded automatically (A-20). | A member can't be routed without it. | Could instead route to a `TABLE_UNKNOWN`; one config flag. |
| A-7 | Country codes are normalised to **ISO-3166 alpha-3** via an alias list (`AU`→`AUS`, `PHIL`→`PHL`). | Sample mixes ISO-3, ISO-2 and non-standard codes. | Table names stay the same; only the mapping list changes. |
| A-8 | **Age and Stale are computed against the feed business date** (from the file name), not today's clock. | Re-running an old file must give the same answer. | Use `CURRENT_DATE` instead: one parameter. |
| A-9 | **Null Last Flight Date ⇒ Stale_Member = 'Y'**. | A member who has never flown is not active. | Could be NULL or 'N'; one rule. |
| A-10 | `Is_Active`: `A` active, `I` inactive. Inactive members are still loaded to country tables. | Only `A` seen; the business may still want inactive members visible. | Filter at routing step. |
| A-11 | Each daily file is a **delta** (new/changed members). Members not in today's file are left unchanged; there are no hard deletes. | "Billions per day" across a "millions" member base suggests repeated/changed records, not a deletion feed. | If full snapshot, add "missing ⇒ inactive/delete" logic. |
| A-12 | `AUS.xlsx`, `IND.xlsx`, `USA.xlsx` are **extra test fixtures** for per-country sources, not a production input format. | Not mentioned in the interface specification; layouts differ from it. | If they are expected target outputs, compare our country tables to them instead. |
| A-13 | Country table naming: `TABLE_<COUNTRY_NAME>` e.g. `TABLE_INDIA`, generated from reference data. | The business asks for `Table_India`. Snowflake upper-cases unquoted identifiers. | Rename template only. |
| A-14 | Repeated `txn_id` on later days is a **status update**; latest feed wins. Sample shows `PENDING`, which implies later change. | Avoids double-counting miles. | If each row is an event, keep history (append-only) instead. |
| A-15 | Snowflake is the production target; DuckDB stands in locally for development and tests. | Snowflake is the target warehouse; a developer laptop or CI runner can't run Snowflake offline. | None for the design. |
| A-16 | Files arrive compressed, possibly split into many parts per day. | Standard for billions of rows; enables parallel COPY. | Single huge file: add a split step. |
| A-17 | Member names are stored as received (no case/title normalisation), only trimmed. | Avoid corrupting names like `McDonald`, `de la Cruz`. | — |
| A-18 | **Ingestion is a daily batch `COPY INTO`** run by a Snowflake Tasks DAG (daily CRON root task) once the day's files are complete. Snowpipe is the fallback. | The specification says "two feeds every day"; the `HHMMSSTT` in the file name is the only hint of several files a day, which batch COPY handles too. | If files arrive continuously and must be loaded within minutes, switch landing to Snowpipe auto-ingest (ADR-003). Nothing after RAW changes. |
| A-19 | **Files land in Azure Blob Storage (ADLS Gen2)**, in a container partitioned by feed and `feed_date`; Snowflake (same Azure region) reads them via a storage integration + external stage. | The specification never says where the files are or which cloud is used. Azure Blob is a common enterprise choice and integrates natively with Snowflake. | If the company is on AWS or GCP, only the stage/integration definition changes (S3 or GCS URL). |
| A-20 | A country code that is a **valid ISO-3166 code but not configured** is a new country: its table is created and registered in `CTL.COUNTRY_CONTROL` automatically (ADR-008). Non-ISO codes are rejected. | New markets should not need a deployment; the ISO check stops typos from creating tables. | If the business wants to approve each new country, set `AUTO_ENABLE_NEW_COUNTRY = FALSE`: the table is created disabled and its rows are held. |
| A-21 | Snowflake **Enterprise** edition (Time Travel above 1 day: Silver 7 days, Gold 11 days). | Retention design in ADR-009. | On Standard edition every table gets at most 1 day; rollback relies on snapshots. |
| A-22 | The source can put a **record count in the `H` header** (or send a trailer / manifest), so each file is reconciled against it. | The spec's header has column names only (G-19). | Until then `EXPECTED_ROWS` is NULL and reconciliation is received = loaded + rejected + held. |
| A-23 | **Disabling a country holds its rows** (kept in Bronze, then in the `processed/` files) and replays them on re-enable; it does not discard them. | Pausing should not lose data. | If the business wants them dropped, the held rows are rejected with reason `COUNTRY_DISABLED` instead. |
| A-24 | Notification thresholds are **placeholders**: files cut-off 03:00, run SLA 06:00 (country local time to agree), volume ±30% vs 7-day average, monthly credit quota with notices at 80% and 100%. | Need operations input. | Values in `CTL.PIPELINE_CONFIG`, no code change. |
| A-25 | The Source System writes a **`_SUCCESS` marker** per feed and `feed_date` after its last data file (optionally with file and record counts). A day is complete when both feeds have one (ADR-012). | Event-driven starts need an unambiguous "done" signal; a fixed time is either too early or too late. | Fall back to an expected file count per feed (config) plus a quiet period with no new files. |
| A-26 | Landing storage account, **Event Grid** subscription, **Storage Queue** and the Snowflake account are in the **same Azure region**; the `Microsoft.EventGrid` provider is registered and Snowflake's service principal can be given *Storage Queue Data Contributor* on the queue. | Needed for the notification integration that auto-refreshes the stage (ADR-012); same region avoids egress and latency. | Without Event Grid, keep the CRON root at the cut-off and refresh the stage directory inside the run (works, but later and less precise). |
| A-27 | Member **history is kept as the pipeline learned it** (SCD2 in `SILVER.MEMBER_HISTORY`, ADR-013): a version starts on the `FEED_DATE` that delivered it, and a late file with older records does not rewrite the past. Gold country tables hold the current version only and remove a member who moved (answers Q-4 as designed). | Keeps every change, including country moves, at one stored copy per version; the current state for the country tables is a filter on the same table. | If history must follow business dates exactly, run `FULL`, which rebuilds it in business order; if history is not wanted at all, Silver can keep only current rows. |
| A-28 | A file whose DOBs are clearly **not `MMDDYYYY`** (more than `DOB_FORMAT_FAIL_PCT`, default 0.1%, have a first pair above 12) is stopped as a whole (DQ-32) instead of being loaded with wrong ages. | One wrong format assumption would corrupt every Age in the file; a few typos should not. | If DDMMYYYY is confirmed (Q-5), change the format in `config/member_layout.yaml`; the check then guards the new format. |
| A-29 | **Reject handling defaults**: auto-retry for 14 days, steward SLA 7 days, rejects kept in Snowflake 90 days then archived to Blob as Parquet; table statistics kept 400 days (ADR-014). | Bounded backlog and storage at millions of rejects a day; a year of trends. | Values in `CTL.PIPELINE_CONFIG`, no code change. |
| A-30 | **Country tables are sized by the member base** (millions of rows), not by the daily feed volume (billions of records). | The specification says "millions of members"; the billions are records per day. | The daily ageing refresh rewrites more partitions; switch Age and Stale to read-time computation in the Gold views (ADR-014). |
| A-31 | The Source System can take a **daily reject feedback file** per feed and date (`outbound/rejects/`) and resend corrected records in a later file. | Most rejects can only be fixed at the source. | Until it can, `SOURCE_FIX` rejects are reported in the run summary only and expire after `REJECTS_KEEP_DAYS`. |
| A-32 | **Staging holds one run only.** `SILVER.STG_MEMBER` is transient and refilled on every run with the typed rows, `Age` and `Stale_Member` (as of the feed date) and DQ flags. | The specification asks for a staging table with these derived columns; one run's rows are all the gate and the MERGE need, and history lives in `SILVER.MEMBER_HISTORY`. | If staging must keep several days for inspection, keep rows per `FEED_DATE` and purge after N days. |

## 2. Gray areas (ambiguous, vague or contradictory in the specification)

| # | Where | What is unclear / contradictory |
|---|---|---|
| G-1 | Column spec | **Key Column = Member Name (Y)**, Member ID (N). Inverse of what makes sense; names are not unique. |
| G-2 | Column spec vs header | Spec has **11 columns incl. Post Code**; header and sample rows have **10** and no Post Code. |
| G-3 | Column spec | Post Code is **INT length 5**, which doesn't work for most countries. |
| G-4 | Column spec | DOB is listed as DATE length 8 but its format (`03051985`) differs from other dates (`YYYYMMDD`). MMDDYYYY or DDMMYYYY? |
| G-5 | Staging sample | DOB shows as `3051985`: leading zero lost, so the staging table typed it as a number. Is staging expected to keep that, or is it a bug to fix? |
| G-6 | Staging sample | **Agent_Name is blank for 4 of 5 rows** in staging though present in the file. Data loss to detect, or intentional? |
| G-7 | Staging sample | Column named **`County`** instead of Country; `Is_Active` became **`FLAG`**; `Enroll_Dt`, `Flight_Dt`, `TIER` renamed. Are these the required staging names? |
| G-8 | Sample rows | Country values `USA`, `IND`, `PHIL`, `CAN`, `AU`: no single standard. `PHIL` (4 chars) isn't ISO. |
| G-9 | Sample rows | State codes `ONT` (Canada, ISO is `ON`) and `NCR` (Philippines region). Is State validated? |
| G-10 | Sample rows | Member IDs `223457`, `22345`, `2256`: different lengths in a VARCHAR(18). Truncation or valid? |
| G-11 | Column spec | Country is **not mandatory** but is what the whole split depends on. |
| G-12 | Column spec | Agent Name is **CHAR(255)** (fixed width, padded) vs Member Name VARCHAR(255). Likely a typo. |
| G-13 | Problem statement | "**Latest record wins**": latest by what? Flight date, enrollment date, file date, or extract time? |
| G-14 | Problem statement | "Millions of members" but "**billions of records every day**". Are records repeated per member per day (history, multiple sources), or is this just a scale target? |
| G-15 | Derived columns | **Stale: "days since Flight_Date > 90"**: since today, or since the feed date? What if Flight Date is null? |
| G-16 | Derived columns | **Age**: as of when (today / feed date / year-end)? Completed years or rounded? |
| G-17 | File spec | "Date and Time format of the File – YYYYMMDD, **HHMMSSTT** or any other format": `TT` meaning (hundredths? AM/PM?), and no actual file name pattern given. |
| G-18 | File spec | Each record **starts with a pipe** (`|H|`, `|D|`). Does it also end with one? Are pipes inside values escaped/quoted? |
| G-19 | File spec | Header only; **no trailer/control record** with row count or checksum to prove completeness. |
| G-20 | JSON feed | Is it one object per file, a JSON array, or NDJSON? |
| G-21 | JSON feed | Partner value `SkyPoints` is the program itself, not a partner airline. Valid? |
| G-22 | JSON feed | Allowed `status` values beyond `COMPLETED`/`PENDING`? Can a transaction be reversed or cancelled? |
| G-23 | JSON feed | `feed_date` inside the payload vs file date: which governs? Can they differ? |
| G-24 | Excel files | Three per-country Excel files with **different layouts** and no Country column are provided but **not mentioned** in the specification. Inputs, expected outputs or distractors? |
| G-25 | Excel files | `IND.xlsx` has **Individual or Corporate (I/C)**, which is not in the spec. Keep it? |
| G-26 | Excel files | `AUS.xlsx` has literal `NULL` text and invalid date `2021-13-13`; `USA.xlsx` stores dates as integers (`1052022`). Reject or repair? |
| G-27 | Country tables | Should a moved member be **deleted** from the old country table, or kept with an inactive/history flag? |
| G-28 | Target platform | "DDL for raw/landing, staging, and country tables (e.g. in Snowflake)": is Snowflake the committed platform, or is the warehouse still open? |

## 3. Data issues found in the samples (evidence)

| Source | Row | Issue | Handled by |
|---|---|---|---|
| Spec sample file | Mateo | Country `PHIL` (non-ISO, 4 chars) | Alias map → `PHL` (DQ-9) |
| Spec sample file | Jacob | Country `AU` (ISO-2) | Alias map → `AUS` (DQ-9) |
| Spec sample file | Nora, Jacob | Member ID `22345`, `2256` shorter than others | DQ-5 warning |
| Spec sample file | All | DOB `MMDDYYYY` vs others `YYYYMMDD` | A-3, per-column format in `config/member_layout.yaml`, DQ-32 file check |
| Spec sample file | All | Post Code missing | A-4, DQ-13 warning |
| Spec sample file | Mateo, Nora, Jacob | State codes `NCR`, `ONT`, `VIC` (not all ISO-3166-2) | DQ-33 with aliases |
| Column spec | — | Key column = Member Name | A-1; DQ-31 still checks the spec's key (Name + DOB under several IDs) |
| Spec sample file | All | Same Enrollment/Flight/DOB/Agent for every member (looks copy-pasted test data) | DQ-15 logic still checked; profile in `CTL.TABLE_STATS` |
| Spec sample file | All | Last flight 2012 → everyone is stale | FR-5; `STALE_PCT` per country in `CTL.TABLE_STATS` |
| Spec staging sample | 4 rows | Agent_Name lost | DQ-26 |
| Spec staging sample | All | DOB `3051985` leading zero lost | FR-3 padding, DQ-10 `REPAIRED` warning |
| Spec staging sample | All | Columns renamed (`County`, `FLAG`, `Enroll_Dt`) | `SILVER.STG_MEMBER` columns follow `CTL.COLUMN_SPEC`; the sample names are mapped in its DDL comments; DQ-13 |
| AUS.xlsx | Mike | DOB = text `NULL` | NULL handling, AGE NULL |
| AUS.xlsx | Jonnathan | Enrollment `2021-13-13` invalid | DQ-3 reject |
| USA.xlsx | All | Dates as ints, no leading zero | Excel adapter pads to 8 |
| USA/AUS.xlsx | Mike | Same name in two countries, different IDs | Shows why name can't be the key (A-1) |
| IND.xlsx | All | Extra `Individual or Corporate` column | Kept in Bronze, ignored downstream (Q-12) |

## 4. Open questions for stakeholders (priority order)

**Must-ask (change the design):**
1. Q-1: Which field is the **unique key**: Member ID or Member Name? The spec says Name. (G-1)
2. Q-2: What decides **"latest"** when a member moves: Last Flight Date, file/extract date, or something else? (G-13)
3. Q-3: Is each daily file a **full snapshot** or a **delta**? If full, should members missing from today's file be deactivated/deleted? (A-11)
4. Q-4: When a member moves country, should they be **removed** from the old country table, or kept as history (SCD Type 2)? Do redemptions need the country **at the time of the transaction**? (G-27) *Designed: removed from the old Gold table; the full history is kept in Silver (SCD2) and `GOLD.VW_MEMBER_REDEMPTIONS` shows the country at transaction time (A-27). Confirm.*
5. Q-5: What is the **DOB format**: MMDDYYYY or DDMMYYYY? (G-4) *Until answered, DQ-32 stops any file that is clearly not MMDDYYYY (A-28).*
6. Q-6: What are the **Excel files** for: extra inputs, expected outputs, or test data? (G-24)

**Should-ask (change rules/validation):**
7. Q-7: Stale and Age: relative to **run date or file business date**? Stale value when Flight Date is null? (G-15, G-16)
8. Q-8: Where should records with **missing/unknown country** go: rejected, or a catch-all table? (G-11)
9. Q-9: What is the official **country code list** (ISO-3?) and should we auto-map `AU`, `PHIL`?
10. Q-10: Is **Post Code** sent or not? If yes, what format? (G-2, G-3)
11. Q-11: What is the valid **Member ID** format/length? (G-10)
12. Q-12: Keep extra source columns like `Individual or Corporate`? (G-25)
13. Q-13: What should happen to **rejected rows**: reported back to the Source System, reprocessed next day, or just logged? *Designed: by reject class: auto-retry, config fix and replay, or a feedback file to the source; nothing is edited by hand (ADR-014, A-29, A-31). Confirm.*
14. Q-14: Can the Source System write a **`_SUCCESS` marker** per feed after the last file of the day (ideally with file and record counts), and can the file have a **trailer record** with a row count/checksum? (G-19, A-25)
15. Q-15: JSON: NDJSON vs array? Full list of `status` values? Can a txn be cancelled? Which date governs: payload `feed_date` or file name? (G-20..G-23)
16. Q-16: What is the **SLA** (by what time must country tables be ready)? Do files arrive once a day, or **throughout the day**? Any near-real-time need? (Decides batch `COPY INTO` vs Snowpipe, A-18)
17. Q-16b: **Where do the files land, and which cloud is the company on** (Azure, AWS, GCP)? Is Snowflake in the same region? (A-19) Can we create an **Event Grid subscription and a Storage Queue** on the landing account? (A-26)
18. Q-17: Is there a **data retention**/GDPR delete requirement for member PII?

**Operations (from the operability design, ADR-006 to ADR-011):**
- Q-21: Can the source add a **record count** to the `H` header, a trailer, or a manifest file per delivery? (A-22, DQ-12)
- Q-22: Who receives the **run summary email** and the immediate alerts, what is the **files cut-off** and the **SLA** for country tables, and what monthly **credit budget** should the Resource Monitor watch? (A-24)
- Q-23: Which Snowflake **edition** is used (Enterprise for Time Travel > 1 day)? Is 7 days on Silver and 11 days on Gold acceptable, or is there an audit requirement for longer? (A-21)
- Q-24: Should new countries be **enabled automatically**, or created disabled until someone approves them? While a country is disabled, should its rows be **held** or dropped? (A-20, A-23)
- Q-25: Can the Source System **consume a daily reject feedback file** and resend corrected records? Who on their side owns it? (A-31)
- Q-26: Are the reject defaults acceptable (auto-retry 14 days, steward SLA 7 days, 90 days in Snowflake then archive), and **who is the data steward** for rejects and new rules? (A-29)

**Nice-to-ask (delivery scope):**
18. Q-18: Is a local engine (DuckDB) acceptable for development and CI, with the Snowflake SQL as the production version, or should we get a shared Snowflake dev account?
19. Q-19: Should the staging column names match the sample (`Mem_Id`, `Enroll_Dt`, `County`, `FLAG`) exactly? (G-7)
20. Q-20: Is a large-volume benchmark (e.g. 10M generated rows) required before go-live, or is the documented scaling design enough?
