"""Thin DuckDB wrapper: connect, render and run the SQL files of sql/duckdb/, create the schema."""

from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import duckdb

from skypoints.config import SQL_DIR, Config
from skypoints.sqlgen import duckdb_macros, render, variables

DIALECT_DIR = SQL_DIR / "duckdb"
_PARAM = re.compile(r"\$(\w+)")
_STATEMENT_END = re.compile(r";[ \t]*(?:--[^\n]*)?$", re.MULTILINE)

SCHEMA_FILES = ("00_schemas.sql", "01_bronze.sql", "02_silver.sql", "03_ctl.sql")
VIEW_FILES = ("20_silver_views.sql", "21_redemption_view.sql")


def connect(path: str | Path = ":memory:") -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(path))


def split_statements(sql: str) -> list[str]:
    """Split a script on semicolons that end a line; drop comment-only chunks."""
    chunks, start = [], 0
    for match in _STATEMENT_END.finditer(sql):
        chunks.append(sql[start : match.start()])
        start = match.end()
    chunks.append(sql[start:])
    statements = []
    for chunk in chunks:
        code = "\n".join(line for line in chunk.splitlines() if not line.strip().startswith("--")).strip()
        if code:
            statements.append(chunk.strip())
    return statements


def context(config: Config, extra: Mapping[str, str] | None = None) -> tuple[dict[str, str], dict[str, Any]]:
    values = variables(config)
    from skypoints.dq.catalogue import rendered_expressions  # local import: catalogue depends on sqlgen

    values.update(rendered_expressions(config, "duckdb"))
    values.update(extra or {})
    return values, duckdb_macros(config)


def render_file(name: str, config: Config, extra: Mapping[str, str] | None = None) -> str:
    values, macros = context(config, extra)
    return render((DIALECT_DIR / name).read_text(encoding="utf-8"), values, macros)


def execute(con: duckdb.DuckDBPyConnection, sql: str, params: Mapping[str, Any] | None = None) -> list[int]:
    """Run every statement of a rendered script; returns the row count reported by each statement."""
    counts = []
    for statement in split_statements(sql):
        used = {k: v for k, v in (params or {}).items() if k in set(_PARAM.findall(statement))}
        result = con.execute(statement, used) if used else con.execute(statement)
        try:
            row = result.fetchone()
        except duckdb.InvalidInputException:
            row = None
        counts.append(int(row[0]) if row and isinstance(row[0], int) else 0)
    return counts


def run_file(
    con: duckdb.DuckDBPyConnection,
    name: str,
    config: Config,
    params: Mapping[str, Any] | None = None,
    extra: Mapping[str, str] | None = None,
) -> list[int]:
    return execute(con, render_file(name, config, extra), params)


def seed_countries(con: duckdb.DuckDBPyConnection, config: Config) -> None:
    for c in config.countries:
        con.execute(
            "INSERT INTO CTL.COUNTRY_CONTROL "
            "(COUNTRY_CODE, COUNTRY_NAME, TARGET_TABLE, ALIASES, IS_ENABLED, UPDATED_AT) "
            "VALUES ($code, $name, $table, $aliases, $enabled, current_timestamp) ON CONFLICT DO NOTHING",
            {"code": c.code, "name": c.name, "table": c.table, "aliases": list(c.aliases), "enabled": c.enabled},
        )


def bootstrap(con: duckdb.DuckDBPyConnection, config: Config) -> None:
    """Create schemas, tables and views (idempotent) and seed the control tables from config/."""
    for name in SCHEMA_FILES:
        run_file(con, name, config)
    seed_countries(con, config)
    from skypoints.dq.gate import seed_rules  # local import: the gate module imports this one

    seed_rules(con, config)
    for name in VIEW_FILES:
        run_file(con, name, config)
    from skypoints.transform.publish_gold import ensure_gold

    ensure_gold(con, config)
    run_file(con, "72_gold_redemption_view.sql", config)
