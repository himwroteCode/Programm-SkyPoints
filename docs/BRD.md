# BRD — SkyPoints Member Data Pipeline

> Business Requirements Document. Audience: business stakeholders, the loyalty operations team, and the engineers who build and run the pipeline.
> Source: the SkyPoints feed interface specification and sample extracts from the Source System.
> Companion docs: [PRD.md](PRD.md) (how to build it), [QUESTIONS.md](QUESTIONS.md) (assumptions, gray areas, open questions), [README](../README.md).

---

## 1. Background

SkyPoints is a global airline loyalty program. Every enrolled member holds a Membership Card used for lounge access, mile redemption and tier tracking. All members (millions) currently live in **one database**. The business wants members **split by country** into per-country tables (e.g. `Table_India`, `Table_USA`) so that each country's operations can work on its own members.

A **Source System** extracts data and delivers **two feeds every day**:

| Feed | Format | Content |
|---|---|---|
| Member profile feed | Pipe-delimited flat file with `H` (header) and `D` (detail) records | One row per member snapshot |
| Redemption feed | Semi-structured JSON from partner airlines | Per member, a list of mileage redemption transactions |

Volume target: **billions of records per day across both feeds.**

## 2. Business problem

1. There is no reliable, repeatable way to route each member to the right country table.
2. Members **move countries**; today a member could end up in two country tables. The business rule is **"latest record wins"**: a member belongs to exactly one country, the one on their most recent record.
3. Source data is dirty (inconsistent country codes, varying ID lengths, mixed date formats, missing values — see §6). Bad data must be caught, not silently loaded.
4. Redemption activity sits in JSON and cannot be queried or joined to members today.
5. The business wants two derived insights per member: **Age** and whether the member is **Stale** (no flight in the last 90 days).

## 3. Business objectives

| # | Objective | Measure of success |
|---|---|---|
| BO-1 | Every valid member lands in exactly one country table | 0 members present in more than one country table after a run |
| BO-2 | Moved members follow "latest record wins" | Member appears only in the country of their latest record |
| BO-3 | Bad records are caught and explained, never silently dropped | 100% of input rows are accounted for: loaded + rejected = received |
| BO-4 | Redemption data is queryable alongside member data | Analysts can run a single SQL join of redemptions to member country/tier |
| BO-5 | Age and Stale_Member are available for every member | Derived columns populated wherever DOB / Flight Date are valid |
| BO-6 | The process scales to billions of rows/day | Design is horizontally scalable and incremental (no full reloads) |
| BO-7 | The process is safe to re-run | Re-running the same day's files produces identical results (idempotent) |

## 4. Scope

**In scope**
- Ingest the daily flat file and JSON feed, which the Source System drops into Azure Blob Storage (assumed; the interface specification doesn't say), into a raw/landing layer.
- Stage, standardise and validate member data; add `Age` and `Stale_Member`.
- Split members into per-country target tables with "latest record wins".
- Flatten the JSON redemption feed into a queryable table; define the join to members.
- Data validations: mandatory fields, key uniqueness, format/domain checks, plus checks for issues seen in the sample data.
- DDL for raw, staging and country tables (Snowflake dialect as the reference target). In the design these are `BRONZE.MEMBER_PROFILE_RAW` (raw/landing), `SILVER.STG_MEMBER` (staging, with `Age` and `Stale_Member`) and the `GOLD` country tables (PRD §5).
- A local runtime (DuckDB) so the full pipeline can be run and walked through on sample data without a cloud account.
- Automated tests (test-first) and small, incremental git commits.

**Out of scope** (unless stakeholders decide otherwise)
- Building the Source System extract itself.
- Real Snowflake account provisioning, CI/CD to cloud, orchestration in production (described, not built).
- BI dashboards, PII masking policies beyond documenting them, GDPR deletion flows.

## 5. Stakeholders

| Stakeholder | Interest |
|---|---|
| Loyalty program owner | Correct country split, trustworthy member counts |
| Country operations teams | Their own country table, up to date daily |
| Partner/finance analysts | Redemptions joined to member tier and country |
| Data engineering | Scalable, testable, re-runnable pipeline |
| Source System team | Clear feedback on rejected records |

## 6. Data issues already visible in the samples (business view)

These are why validation is a first-class requirement. Full technical list is in PRD §7.

- **Country codes are inconsistent**: `USA`, `IND`, `CAN` (ISO-3), `AU` (ISO-2), `PHIL` (not a standard code).
- **Member IDs have different lengths**: `223457`, `22345`, `2256`, which suggests truncation or different ID schemes.
- **DOB is in a different date format** (`03051985`, MMDDYYYY or DDMMYYYY?) from the other dates (`YYYYMMDD`), and the staging sample shows it lost its leading zero (`3051985`).
- **Agent name was lost** for 4 of 5 members between file and staging.
- **Post Code is in the spec but not in the file layout.**
- **Spec marks Member Name as the key column, not Member ID.**
- The Excel samples (`AUS.xlsx`, `IND.xlsx`, `USA.xlsx`) use **three different column layouts**, the literal text `NULL`, an impossible date `2021-13-13`, and US dates stored as numbers without leading zeros (`6152022`).
- The same name (`Mike`) appears in both `AUS.xlsx` and `USA.xlsx`, which is exactly the "moved country" case.

## 7. Business rules

| ID | Rule |
|---|---|
| BR-1 | A member's country is taken from their **latest** record. "Latest" is decided by the most recent business date of the record (see PRD §6.4 for the exact ordering). |
| BR-2 | One member = one row in exactly one country table. |
| BR-3 | Records failing mandatory checks (Member Name, Member ID, Enrollment Date) are **rejected** to an error table with a reason, not loaded. |
| BR-4 | Records with an unrecognised country are **not** loaded into a country table; they are quarantined for review. |
| BR-5 | `Age` = completed years between DOB and the run's business date. |
| BR-6 | `Stale_Member` = `Y` when days between Last Flight Date and the run's business date is **greater than 90**, else `N`. |
| BR-7 | Every input row is traceable to its source file and line. |
| BR-8 | Redemptions join to members by Member ID. Redemptions for unknown members are kept and flagged, not dropped. |

## 8. Non-functional requirements (business level)

- **Scale**: billions of rows/day; cost grows linearly with volume, not with history.
- **Freshness**: country tables updated once per daily feed by a scheduled batch load. Same-day SLA assumed. Continuous (near-real-time) loading is a fallback option, not the default.
- **Reliability**: re-runnable, idempotent, with an audit trail of every load.
- **Data quality visibility**: a per-run summary of received / loaded / rejected counts by reason.
- **Security**: member data is PII (name, DOB); access to country tables is restricted by role.
- **Maintainability**: clean code, automated tests, documented decisions.

## 9. Expected outputs

1. DDL for raw/landing, staging and country-specific target tables (Snowflake).
2. Staging load with derived `Age` and `Stale_Member` columns.
3. Transformation logic (SQL and/or Python) to split members per country with "latest record wins".
4. JSON redemption feed flattened into a queryable table + documented join to member data.
5. Data validations: mandatory fields, key uniqueness, and checks for issues in the sample data.
6. A walkthrough of the pipeline end to end on the sample data.
7. Production-quality code with automated tests, small incremental commits and documented design decisions.

## 10. Assumptions (business)

Full list with rationale in [QUESTIONS.md](QUESTIONS.md#1-assumptions).

- Member ID, not Member Name, is the real business key; the "Key Column = Member Name" flag in the spec is treated as a probable error (flagged as a question).
- Country tables are created per **canonical ISO-3 country code**, with friendly names like `TABLE_INDIA`.
- "Latest" means latest by Last Flight Date, then file date, then file line number.
- Stale and Age are computed against the **feed's business date**, not the wall-clock time, so re-runs are reproducible.
