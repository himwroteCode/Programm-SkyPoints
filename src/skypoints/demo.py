"""The local walkthrough: `skypoints demo` (or `make demo`).

Runs the sample feeds day by day into a fresh DuckDB file and prints what each step shows:
  1. Day 1: the specification's sample → one member per country table, Age and Stale derived, DQ-5 warnings.
  2. Day 2: Elena moves USA → IND, a status update for RX10092, rejected rows, an orphan redemption.
  3. Day 2 again: the files are skipped as already loaded; nothing changes.
  4. Excel samples via the adapter: Mike flies in the USA, later in Australia → moves country;
     Jonnathan is rejected for an invalid enrollment date.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb

from skypoints import pipeline
from skypoints.config import PROJECT_ROOT, load_config
from skypoints.db import bootstrap, connect
from skypoints.ingest.excel_adapter import convert_workbook, write_member_file
from skypoints.report import database_report, format_run, format_table

SAMPLE = PROJECT_ROOT / "data" / "sample"


def _show(con: duckdb.DuckDBPyConnection, title: str, sql: str) -> None:
    cur = con.execute(sql)
    print(f"\n{title}\n" + format_table([d[0] for d in cur.description], cur.fetchall()))


def _step(title: str) -> None:
    print(f"\n{'=' * 100}\n{title}\n{'=' * 100}")


def run_demo(db: Path, work_dir: Path | None = None, keep_open: bool = False) -> duckdb.DuckDBPyConnection | None:
    config = load_config()
    for path in (db, Path(f"{db}.wal")):
        path.unlink(missing_ok=True)
    con = connect(db)
    bootstrap(con, config)
    work = work_dir or PROJECT_ROOT / "data" / "generated"

    _step("Day 1 - the sample from the interface specification")
    day1 = pipeline.run(
        con,
        config,
        members=[SAMPLE / "members_20240115_09000000.txt"],
        redemptions=[SAMPLE / "redemptions_20240115_09000000.json"],
    )
    print(format_run(day1))
    _show(
        con,
        "Country tables after day 1",
        " UNION ALL ".join(
            f"SELECT '{t}' AS GOLD_TABLE, MEMBER_ID, MEMBER_NAME, COUNTRY_CODE, DOB, AGE, LAST_FLIGHT_DATE, "
            f"STALE_MEMBER FROM GOLD.{t}"
            for t in ("TABLE_USA", "TABLE_INDIA", "TABLE_PHILIPPINES", "TABLE_CANADA", "TABLE_AUSTRALIA")
        ),
    )

    _step("Day 2 - Elena moves USA -> IND, RX10092 completes, bad rows are rejected")
    day2 = [SAMPLE / "members_20240116_09000000.txt"], [SAMPLE / "redemptions_20240116_09000000.ndjson"]
    print(format_run(pipeline.run(con, config, members=day2[0], redemptions=day2[1])))
    _show(
        con,
        "Elena in SILVER.MEMBER_HISTORY (SCD2)",
        "SELECT MEMBER_ID, COUNTRY_CODE, LAST_FLIGHT_DATE, VALID_FROM, VALID_TO, IS_CURRENT, LAST_RUN_ID "
        "FROM SILVER.MEMBER_HISTORY WHERE MEMBER_ID = '223457' ORDER BY VALID_FROM",
    )
    _show(
        con,
        "Elena in Gold: only in TABLE_INDIA",
        "SELECT 'TABLE_USA' AS GOLD_TABLE, count(*) AS ROWS FROM GOLD.TABLE_USA WHERE MEMBER_ID = '223457' "
        "UNION ALL SELECT 'TABLE_INDIA', count(*) FROM GOLD.TABLE_INDIA WHERE MEMBER_ID = '223457'",
    )
    _show(
        con,
        "Redemptions joined back to members (GOLD.VW_MEMBER_REDEMPTIONS)",
        "SELECT TXN_ID, MEMBER_ID, MEMBER_NAME, TXN_DATE, MILES_REDEEMED, STATUS, COUNTRY_CODE, COUNTRY_AT_TXN, "
        "IS_ORPHAN FROM GOLD.VW_MEMBER_REDEMPTIONS ORDER BY TXN_ID",
    )
    _show(
        con,
        "Rejected rows (SILVER.REJECTS)",
        "SELECT RUN_ID, FEED_TYPE, SOURCE_LINE_NO AS LINE, RECORD_KEY, REASON_CODE, REJECT_CLASS, REASON_DETAIL "
        "FROM SILVER.REJECTS ORDER BY REJECT_ID",
    )

    _step("Day 2 again - same files, nothing changes (idempotent)")
    print(format_run(pipeline.run(con, config, members=day2[0], redemptions=day2[1])))

    _step("Excel samples via the adapter - USA on 2024-02-01, then AUS and IND on 2024-02-02")
    usa = write_member_file(convert_workbook(SAMPLE / "excel" / "USA.xlsx"), work / "excel" / "usa_members.txt")
    aus_ind = convert_workbook(SAMPLE / "excel" / "AUS.xlsx") + convert_workbook(SAMPLE / "excel" / "IND.xlsx")
    aus_ind_file = write_member_file(aus_ind, work / "excel" / "aus_ind_members.txt")
    print(format_run(pipeline.run(con, config, members=[usa], feed_date=date(2024, 2, 1))))
    print(format_run(pipeline.run(con, config, members=[aus_ind_file], feed_date=date(2024, 2, 2))))
    _show(
        con,
        "Mike in SILVER.MEMBER_HISTORY: latest flight (2022-08-01, AUS) wins",
        "SELECT MEMBER_ID, MEMBER_NAME, COUNTRY_CODE, LAST_FLIGHT_DATE, DOB, AGE, VALID_FROM, VALID_TO, IS_CURRENT "
        "FROM SILVER.MEMBER_HISTORY WHERE MEMBER_NAME = 'Mike' ORDER BY VALID_FROM",
    )

    _step("Report (skypoints report)")
    print(database_report(con))
    if keep_open:
        return con
    con.close()
    return None
