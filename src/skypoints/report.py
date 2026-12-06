"""Plain-text run summary and database report (FR-10). The production equivalent is the run summary email."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import duckdb

from skypoints.pipeline import RunResult
from skypoints.transform.publish_gold import country_tables

ICONS = {"OK": "✅", "WARN": "⚠", "CRITICAL": "❌"}


def format_table(headers: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    cells = [[("" if v is None else str(v)) for v in row] for row in rows]
    widths = [max(len(h), *(len(r[i]) for r in cells)) if cells else len(h) for i, h in enumerate(headers)]
    line = "  ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)).rstrip()
    rule = "  ".join("-" * w for w in widths)
    body = ["  ".join(v.ljust(w) for v, w in zip(r, widths, strict=True)).rstrip() for r in cells]
    return "\n".join([line, rule, *body])


def _query(con: duckdb.DuckDBPyConnection, sql: str, params: dict | None = None) -> tuple[list[str], list[tuple]]:
    cur = con.execute(sql, params or {})
    return [d[0] for d in cur.description], cur.fetchall()


def _section(title: str, con: duckdb.DuckDBPyConnection, sql: str, params: dict | None = None) -> str:
    headers, rows = _query(con, sql, params)
    return f"\n{title}\n" + (format_table(headers, rows) if rows else "(none)")


def format_run(result: RunResult) -> str:
    icon = ICONS.get(result.summary_status, "")
    lines = [f"{icon} {result.run_id} {result.status} ({result.summary_status})"]
    if result.error:
        lines.append(f"  error: {result.error}")
    rows = [(feed, c.received, c.loaded, c.rejected, c.held) for feed, c in result.feeds.items()]
    lines.append(format_table(["FEED", "RECEIVED", "LOADED", "REJECTED", "HELD"], rows))
    lines.append(f"new member versions: {result.new_versions}   members moved country: {result.members_moved}")
    lines += [f"skipped (already loaded): {name}" for name in result.skipped_files]
    lines += [f"note: {w}" for w in result.warnings]
    return "\n".join(lines)


def database_report(con: duckdb.DuckDBPyConnection) -> str:
    parts = [
        _section(
            "Runs",
            con,
            "SELECT RUN_ID, STATUS, SUMMARY_STATUS AS SUMMARY, FROM_FEED_DATE, TO_FEED_DATE, "
            "ROWS_RECEIVED AS RECEIVED, "
            "ROWS_LOADED AS LOADED, ROWS_REJECTED AS REJECTED, ROWS_HELD AS HELD, NEW_VERSIONS, MEMBERS_MOVED "
            "FROM CTL.PIPELINE_RUN ORDER BY RUN_ID",
        ),
        _section(
            "Files",
            con,
            "SELECT RUN_ID, FEED_TYPE, FILE_NAME, FEED_DATE, ROWS_RECEIVED, STATUS FROM CTL.FILE_REGISTRY "
            "ORDER BY REGISTERED_AT",
        ),
    ]
    union = " UNION ALL ".join(
        f"SELECT '{table}' AS GOLD_TABLE, '{code}' AS COUNTRY, count(*) AS MEMBERS, "
        f"count(*) FILTER (WHERE STALE_MEMBER = 'Y') AS STALE, count(PREVIOUS_COUNTRY_CODE) AS MOVED_IN "
        f"FROM GOLD.{table}"
        for code, table, _ in country_tables(con)
    )
    parts.append(_section("Gold country tables", con, union + " ORDER BY GOLD_TABLE"))
    parts.append(
        _section(
            "Rejects by rule",
            con,
            "SELECT FEED_TYPE, REASON_CODE, REJECT_CLASS, count(*) AS ROWS, min(RECORD_KEY) AS EXAMPLE_KEY, "
            "min(REASON_DETAIL) AS RULE FROM SILVER.REJECTS GROUP BY ALL ORDER BY FEED_TYPE, REASON_CODE",
        )
    )
    parts.append(
        _section(
            "Warnings by rule",
            con,
            "SELECT d.FEED_TYPE, d.RULE_ID, sum(d.FAILED_ROWS) AS ROWS, min(r.DESCRIPTION) AS RULE "
            "FROM CTL.DQ_RESULTS d LEFT JOIN CTL.DQ_RULE r ON r.RULE_ID = d.RULE_ID AND r.SEVERITY = d.SEVERITY "
            "WHERE d.SEVERITY = 'WARN' AND d.FAILED_ROWS > 0 GROUP BY ALL ORDER BY d.FEED_TYPE, d.RULE_ID",
        )
    )
    parts.append(
        _section(
            "Country moves (SILVER.MEMBER_HISTORY)",
            con,
            "SELECT MEMBER_ID, MEMBER_NAME, PREVIOUS_COUNTRY_CODE AS FROM_COUNTRY, COUNTRY_CODE AS TO_COUNTRY, "
            "VALID_FROM AS MOVED_ON FROM GOLD.V_MEMBER_HISTORY WHERE IS_COUNTRY_MOVE ORDER BY VALID_FROM, MEMBER_ID",
        )
    )
    parts.append(
        _section(
            "Table statistics, last run (DQ-39 flow balance)",
            con,
            "SELECT TABLE_NAME, ROWS_BEFORE AS BEFORE, ROWS_INSERTED AS INSERTED, ROWS_UPDATED AS UPDATED, "
            "ROWS_DELETED AS DELETED, ROWS_AFTER AS AFTER, FLOW_BALANCED AS BALANCED FROM CTL.TABLE_STATS "
            "WHERE RUN_ID = (SELECT max(RUN_ID) FROM CTL.TABLE_STATS) ORDER BY TABLE_NAME",
        )
    )
    return "\n".join(parts).lstrip("\n")
