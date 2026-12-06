"""Data quality rule catalogue (config/dq_rules.yaml) rendered into SQL.

The column rules DQ-1..DQ-4 are generated from config/member_layout.yaml (the specification's column
table), so a change of length or mandatory flag there changes the checks without code.
"""

from __future__ import annotations

from dataclasses import dataclass

from skypoints.config import Config


@dataclass(frozen=True)
class Rule:
    id: str
    description: str
    feed: str
    level: str
    severity: str
    reject_class: str | None = None
    fails_when: str | None = None
    sql: str | None = None
    checked_in: str | None = None
    column: str | None = None


def _column_rules(config: Config) -> list[Rule]:
    rules: list[Rule] = []
    for col in config.member_layout.columns:
        if col.mandatory and col.null_rule:
            predicate = f"{col.name}_S IS NULL"
            if col.type == "DATE":
                predicate += f" OR {col.name} IS NULL"
                description = f"{col.name} is present and a valid {col.format} date"
            else:
                description = f"{col.name} is present"
            rules.append(
                Rule(col.null_rule, description, "MEMBER", "ROW", "REJECT", "SOURCE_FIX", predicate, column=col.name)
            )
    for col in config.member_layout.columns:
        if col.length is None or col.type == "DATE":
            continue  # dates are checked by parsing (DQ-3, DQ-10)
        severity, reject_class = ("REJECT", "SOURCE_FIX") if col.mandatory else ("WARN", None)
        rules.append(
            Rule(
                "DQ-4",
                f"{col.name} is at most {col.length} characters"
                + ("" if col.mandatory else " (longer values are loaded as NULL)"),
                "MEMBER",
                "ROW",
                severity,
                reject_class,
                f"length({col.name}_S) > {col.length}",
                column=col.name,
            )
        )
    return rules


def load_rules(config: Config) -> list[Rule]:
    rules: list[Rule] = []
    for raw in config.dq_rules:
        if raw.get("generated") == "member_columns":
            rules += _column_rules(config)
            continue
        rules.append(
            Rule(
                id=raw["id"],
                description=raw["description"],
                feed=raw["feed"],
                level=raw["level"],
                severity=raw["severity"],
                reject_class=raw.get("reject_class"),
                fails_when=raw.get("fails_when"),
                sql=raw.get("sql"),
                checked_in=raw.get("checked_in"),
            )
        )
    return rules


def row_rules(config: Config, feed: str, severity: str) -> list[Rule]:
    return [r for r in load_rules(config) if r.feed == feed and r.fails_when and r.severity == severity]


def _reject_reason(rules: list[Rule]) -> str:
    if not rules:
        return "CAST(NULL AS VARCHAR)"
    whens = "\n           ".join(f"WHEN {r.fails_when} THEN '{r.id}'" for r in rules)
    return f"CASE {whens}\n       END"


def _warnings(rules: list[Rule], dialect: str) -> str:
    items = ",\n           ".join(f"CASE WHEN {r.fails_when} THEN '{r.id}' END" for r in rules)
    if dialect == "duckdb":
        if not rules:
            return "CAST([] AS VARCHAR[])"
        return f"list_filter([\n           {items}\n       ], lambda x: x IS NOT NULL)"
    return f"ARRAY_COMPACT(ARRAY_CONSTRUCT(\n           {items}\n       ))"


def rendered_expressions(config: Config, dialect: str) -> dict[str, str]:
    """SQL for the DQ_REJECT_REASON and DQ_WARNINGS columns of the cleansing views."""
    out: dict[str, str] = {}
    for feed in ("MEMBER", "REDEMPTION"):
        prefix = feed.lower()
        out[f"{prefix}_reject_reason"] = _reject_reason(row_rules(config, feed, "REJECT"))
        out[f"{prefix}_warnings"] = _warnings(row_rules(config, feed, "WARN"), dialect)
    return out
