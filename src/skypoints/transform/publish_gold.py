"""Gold step: country tables from SILVER.V_MEMBER_CURRENT (FR-7), ageing refresh (FR-21), table stats (FR-22)."""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

from skypoints.config import Config
from skypoints.db import run_file


@dataclass(frozen=True)
class TableStat:
    table_name: str
    country_code: str | None
    before: int
    inserted: int
    updated: int
    deleted: int
    after: int

    @property
    def balanced(self) -> bool:
        return self.before + self.inserted - self.deleted == self.after


def country_tables(con: duckdb.DuckDBPyConnection, enabled_only: bool = False) -> list[tuple[str, str, bool]]:
    """(country code, table, enabled) for every row of CTL.COUNTRY_CONTROL."""
    sql = "SELECT COUNTRY_CODE, TARGET_TABLE, IS_ENABLED FROM CTL.COUNTRY_CONTROL"
    if enabled_only:
        sql += " WHERE IS_ENABLED"
    return con.execute(sql + " ORDER BY COUNTRY_CODE").fetchall()


def gold_union(con: duckdb.DuckDBPyConnection) -> str:
    """All country tables as one relation, with the country each row is stored under."""
    parts = [f"SELECT *, '{code}' AS TABLE_COUNTRY FROM GOLD.{table}" for code, table, _ in country_tables(con)]
    return "\nUNION ALL ".join(parts) or "SELECT NULL AS MEMBER_ID, NULL AS TABLE_COUNTRY WHERE FALSE"


def ensure_gold(con: duckdb.DuckDBPyConnection, config: Config) -> None:
    """Create a table and a view per country (idempotent), plus the history view."""
    for code, table, _ in country_tables(con):
        run_file(con, "05_gold.sql", config, extra={"table": table})
        view = table.replace("TABLE_", "V_", 1)
        run_file(con, "70_gold_views.sql", config, extra={"view": view, "country_code": code})
    run_file(con, "71_gold_history_view.sql", config)


def _count(con: duckdb.DuckDBPyConnection, table: str) -> int:
    return con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def record_stat(con: duckdb.DuckDBPyConnection, run_id: str, stat: TableStat, stale_pct: float | None = None) -> None:
    con.execute(
        "INSERT INTO CTL.TABLE_STATS SELECT $run, AS_OF_DATE, $table, $country, $before, $ins, $upd, $del, $after, "
        "$balanced, $stale, current_timestamp FROM CTL.AS_OF",
        {
            "run": run_id,
            "table": stat.table_name,
            "country": stat.country_code,
            "before": stat.before,
            "ins": stat.inserted,
            "upd": stat.updated,
            "del": stat.deleted,
            "after": stat.after,
            "balanced": stat.balanced,
            "stale": stale_pct,
        },
    )


def publish_gold(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> list[TableStat]:
    """Upsert this run's changed members into their country table, delete movers, refresh Age/Stale."""
    stats = []
    for code, table, _ in country_tables(con, enabled_only=True):
        name = f"GOLD.{table}"
        before = _count(con, name)
        changed = con.execute(
            f"SELECT count(*) FILTER (WHERE g.MEMBER_ID IS NULL), count(g.MEMBER_ID) "
            f"FROM SILVER.V_MEMBER_CURRENT c LEFT JOIN {name} g ON g.MEMBER_ID = c.MEMBER_ID "
            f"WHERE c.LAST_RUN_ID = $run AND c.COUNTRY_CODE = $code",
            {"run": run_id, "code": code},
        ).fetchone()
        counts = run_file(
            con, "50_publish_gold.sql", config, {"run_id": run_id}, extra={"table": table, "country_code": code}
        )
        stat = TableStat(name, code, before, changed[0], changed[1], counts[-1], _count(con, name))
        stale = con.execute(
            f"SELECT round(100.0 * count(*) FILTER (WHERE STALE_MEMBER = 'Y') / nullif(count(*), 0), 2) FROM {name}"
        ).fetchone()[0]
        stats.append(stat)
        record_stat(con, run_id, stat, stale)
    for _, table, _ in country_tables(con):
        run_file(con, "57_refresh_derived.sql", config, extra={"table": table})
    return stats
