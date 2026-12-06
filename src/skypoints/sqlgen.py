"""Renders the SQL templates in sql/<dialect>/.

Templates use two placeholders:
  {{ name }}            a value from config (e.g. {{ stale_after_days }}) or generated SQL (the DQ expressions)
  {{ MACRO(a, b) }}     a dialect macro, so one business rule (Age, Stale, date parsing) has one definition
                        per dialect instead of being repeated in every file.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from typing import Any

from skypoints.config import Config

_PLACEHOLDER = re.compile(r"\{\{\s*(\w+)(?:\(([^{}]*)\))?\s*\}\}")

STRPTIME_FORMATS = {"YYYYMMDD": "%Y%m%d", "MMDDYYYY": "%m%d%Y", "DDMMYYYY": "%d%m%Y"}

Macro = Callable[..., str]


def _sql_list(values: list[Any]) -> str:
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def duckdb_macros(config: Config) -> dict[str, Macro]:
    stale_days = int(config.params["stale_after_days"])
    layout = config.member_layout

    def to_date(expr: str, column: str) -> str:  # the column's format comes from member_layout.yaml
        return parse_date(expr, layout.column(column).format or "YYYYMMDD")

    def fit(expr: str, column: str) -> str:
        col = layout.column(column)
        if col.mandatory or col.length is None:
            return expr
        return f"CASE WHEN length({expr}) > {col.length} THEN NULL ELSE {expr} END"

    def parse_date(expr: str, fmt: str) -> str:
        pattern = STRPTIME_FORMATS[fmt]
        return f"CASE WHEN regexp_full_match({expr}, '[0-9]{{8}}') THEN try_strptime({expr}, '{pattern}')::DATE END"

    return {
        "PARSE_DATE": parse_date,
        "CLEAN": lambda expr: f"CASE WHEN upper(trim({expr})) IN ('', 'NULL') THEN NULL ELSE trim({expr}) END",
        "TO_DATE": to_date,
        "FIT": fit,
        "DIGITS_ONLY": lambda expr: f"regexp_full_match({expr}, '[0-9]+')",
        "ORDER_KEY": lambda last_flight, feed_date: (
            f"strftime(coalesce({last_flight}, DATE '0001-01-01'), '%Y%m%d') || strftime({feed_date}, '%Y%m%d')"
        ),
        "DAYS": lambda start, end: f"date_diff('day', {start}, {end})",
        "AGE": lambda dob, ref: (
            f"(date_diff('year', {dob}, {ref}) - "
            f"CASE WHEN strftime({dob}, '%m%d') > strftime({ref}, '%m%d') THEN 1 ELSE 0 END)"
        ),
        "STALE": lambda last_flight, ref: (
            f"CASE WHEN {last_flight} IS NULL OR date_diff('day', {last_flight}, {ref}) > {stale_days} "
            f"THEN 'Y' ELSE 'N' END"
        ),
    }


SNOWFLAKE_FORMATS = {"YYYYMMDD": "YYYYMMDD", "MMDDYYYY": "MMDDYYYY", "DDMMYYYY": "DDMMYYYY"}


def snowflake_macros(config: Config) -> dict[str, Macro]:
    """The same business rules as duckdb_macros, in Snowflake SQL."""
    stale_days = int(config.params["stale_after_days"])
    layout = config.member_layout

    def parse_date(expr: str, fmt: str) -> str:
        return f"IFF(REGEXP_LIKE({expr}, '[0-9]{{8}}'), TRY_TO_DATE({expr}, '{SNOWFLAKE_FORMATS[fmt]}'), NULL)"

    def fit(expr: str, column: str) -> str:
        col = layout.column(column)
        if col.mandatory or col.length is None:
            return expr
        return f"IFF(LENGTH({expr}) > {col.length}, NULL, {expr})"

    return {
        "PARSE_DATE": parse_date,
        "TO_DATE": lambda expr, column: parse_date(expr, layout.column(column).format or "YYYYMMDD"),
        "CLEAN": lambda expr: f"IFF(UPPER(TRIM({expr})) IN ('', 'NULL'), NULL, TRIM({expr}))",
        "FIT": fit,
        "DIGITS_ONLY": lambda expr: f"REGEXP_LIKE({expr}, '[0-9]+')",
        "ORDER_KEY": lambda last_flight, feed_date: (
            f"TO_CHAR(COALESCE({last_flight}, '0001-01-01'::DATE), 'YYYYMMDD') || TO_CHAR({feed_date}, 'YYYYMMDD')"
        ),
        "DAYS": lambda start, end: f"DATEDIFF(day, {start}, {end})",
        "AGE": lambda dob, ref: (
            f"(DATEDIFF(year, {dob}, {ref}) - IFF(TO_CHAR({dob}, 'MMDD') > TO_CHAR({ref}, 'MMDD'), 1, 0))"
        ),
        "STALE": lambda last_flight, ref: (
            f"IFF({last_flight} IS NULL OR DATEDIFF(day, {last_flight}, {ref}) > {stale_days}, 'Y', 'N')"
        ),
    }


def variables(config: Config) -> dict[str, str]:
    p = config.params
    limits = p["reject_threshold"]
    return {
        "min_rows": str(int(limits["min_rows"])),
        "max_reject_pct": str(float(limits["max_pct"])),
        "stale_after_days": str(int(p["stale_after_days"])),
        "member_id_length": str(int(p["member_id_length"])),
        "tiers": _sql_list(p["tiers"]),
        "active_flags": _sql_list(p["active_flags"]),
        "redemption_statuses": _sql_list(p["redemption_statuses"]),
        "final_statuses": _sql_list(p["final_statuses"]),
        "min_age": str(int(p["min_age"])),
        "max_age": str(int(p["max_age"])),
        "dob_format_fail_pct": str(float(p["dob_format_fail_pct"])),
    }


def render(sql: str, values: Mapping[str, str], macros: Mapping[str, Macro]) -> str:
    """Replace placeholders until none is left (generated SQL may itself use macros)."""

    def replace(match: re.Match[str]) -> str:
        name, args = match.group(1), match.group(2)
        if args is None:
            if name not in values:
                raise KeyError(f"no value for template variable {{{{ {name} }}}}")
            return values[name]
        quoted = name.endswith("_Q") and name[:-2] in macros  # for SQL inside a string literal
        macro = macros.get(name[:-2] if quoted else name)
        if macro is None:
            raise KeyError(f"unknown SQL macro {name}()")
        sql = macro(*[a.strip() for a in args.split(",")])
        return sql.replace("'", "''") if quoted else sql

    for _ in range(5):
        rendered = _PLACEHOLDER.sub(replace, sql)
        if rendered == sql:
            return rendered
        sql = rendered
    return sql
