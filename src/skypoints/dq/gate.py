"""DQ gate: rejects to SILVER.REJECTS, counts to CTL.DQ_RESULTS, file checks and the reject threshold."""

from __future__ import annotations

from dataclasses import dataclass, field

import duckdb

from skypoints.config import Config
from skypoints.db import context, run_file
from skypoints.dq.catalogue import Rule, load_rules
from skypoints.ingest.flat_file import FileRejected
from skypoints.sqlgen import render


class GateBlocked(Exception):
    """A run-level rule failed: nothing is published (severity FAIL_RUN)."""

    def __init__(self, rule_id: str, detail: str) -> None:
        super().__init__(f"{rule_id}: {detail}")
        self.rule_id = rule_id
        self.detail = detail


@dataclass
class GateResult:
    feed: str
    received: int
    rejected: int
    held: int
    warnings: list[str] = field(default_factory=list)

    @property
    def reject_pct(self) -> float:
        return 100.0 * self.rejected / self.received if self.received else 0.0


def seed_rules(con: duckdb.DuckDBPyConnection, config: Config) -> None:
    con.execute("DELETE FROM CTL.DQ_RULE")
    con.executemany(
        "INSERT INTO CTL.DQ_RULE VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (r.id, r.description, r.feed, r.level, r.severity, r.reject_class, r.fails_when or r.sql, r.column)
            for r in load_rules(config)
        ],
    )


def _query(con: duckdb.DuckDBPyConnection, rule: Rule, config: Config, run_id: str) -> int:
    values, macros = context(config)
    sql = render(rule.sql or "", values, macros)
    params = {"run_id": run_id} if "$run_id" in sql else {}
    return len(con.execute(sql, params).fetchall())


def check_member_file_rules(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> None:
    for rule in load_rules(config):
        if rule.feed == "MEMBER" and rule.level == "FILE" and rule.sql and _query(con, rule, config, run_id):
            raise FileRejected(rule.id, rule.description)


def record_results(con: duckdb.DuckDBPyConnection, run_id: str, feed: str, config: Config) -> None:
    """One CTL.DQ_RESULTS row per rule of the feed: rows failing it in this run."""
    table = "SILVER.STG_MEMBER" if feed == "MEMBER" else "SILVER.STG_REDEMPTION"
    checked = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    seen: set[tuple[str, str]] = set()
    for rule in load_rules(config):
        if rule.feed != feed or (rule.id, rule.severity) in seen:
            continue  # generated column rules share one id per severity (DQ-4)
        seen.add((rule.id, rule.severity))
        if rule.fails_when:
            column = "DQ_REJECT_REASON = $id" if rule.severity == "REJECT" else "list_contains(DQ_WARNINGS, $id)"
            failed = con.execute(f"SELECT count(*) FROM {table} WHERE {column}", {"id": rule.id}).fetchone()[0]
        elif rule.sql and rule.level != "FILE":
            failed = _query(con, rule, config, run_id)
        else:
            continue
        con.execute(
            "INSERT INTO CTL.DQ_RESULTS VALUES ($run_id, $rule, $feed, $level, $severity, $failed, $checked, "
            "current_timestamp)",
            {
                "run_id": run_id,
                "rule": rule.id,
                "feed": feed,
                "level": rule.level,
                "severity": rule.severity,
                "failed": failed,
                "checked": checked,
            },
        )


def check_threshold(result: GateResult, config: Config) -> None:
    limits = config.params["reject_threshold"]
    if result.received >= int(limits["min_rows"]) and result.reject_pct > float(limits["max_pct"]):
        raise GateBlocked(
            "DQ-29",
            f"{result.feed}: {result.rejected} of {result.received} rows rejected "
            f"({result.reject_pct:.2f}% > {limits['max_pct']}%)",
        )
    if result.rejected and result.reject_pct > float(limits["soft_pct"]):
        result.warnings.append(f"DQ-29: {result.feed} reject rate {result.reject_pct:.2f}% above the soft limit")


def run_member_gate(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> GateResult:
    check_member_file_rules(con, run_id, config)
    run_file(con, "30_dq.sql", config, {"run_id": run_id})
    record_results(con, run_id, "MEMBER", config)
    received, rejected, held = con.execute(
        "SELECT count(*), count(DQ_REJECT_REASON), count(*) FILTER (WHERE IS_HELD AND DQ_REJECT_REASON IS NULL) "
        "FROM SILVER.STG_MEMBER"
    ).fetchone()
    result = GateResult("MEMBER", received, rejected, held)
    check_threshold(result, config)
    return result
