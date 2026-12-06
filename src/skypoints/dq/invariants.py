"""Runs sql/duckdb/55_invariants.sql: every check must return no rows."""

from __future__ import annotations

import re
from collections.abc import Iterable

import duckdb

from skypoints.config import Config
from skypoints.db import render_file

_CHECK = re.compile(r"^-- check: (\w+) (.+)$", re.MULTILINE)


def load_checks(config: Config, extra: dict[str, str] | None = None) -> list[tuple[str, str, str]]:
    """(layer, name, sql) for every check in the file."""
    sql = render_file("55_invariants.sql", config, extra)
    matches = list(_CHECK.finditer(sql))
    checks = []
    for i, match in enumerate(matches):
        end = matches[i + 1].start() if i + 1 < len(matches) else len(sql)
        body = sql[match.end() : end].strip().rstrip(";")
        checks.append((match.group(1), match.group(2).strip(), body))
    return checks


def check_invariants(
    con: duckdb.DuckDBPyConnection,
    config: Config,
    layers: Iterable[str] = ("SILVER", "GOLD"),
    extra: dict[str, str] | None = None,
) -> dict[str, int]:
    """Returns {check name: violating rows} for every failing check; empty when all hold."""
    from skypoints.transform.publish_gold import gold_union

    wanted = set(layers)
    failures = {}
    for layer, name, sql in load_checks(config, {"gold_union": gold_union(con), **(extra or {})}):
        if layer in wanted:
            count = len(con.execute(sql).fetchall())
            if count:
                failures[name] = count
    return failures
