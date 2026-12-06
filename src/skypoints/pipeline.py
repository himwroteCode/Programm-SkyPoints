"""One pipeline run: the local equivalent of the Snowflake Tasks DAG (sql/snowflake/90_tasks.sql).

Bronze load → staging → DQ gate → (one transaction) Silver MERGE → Gold publish → ageing refresh →
statistics → invariants. A file-level failure, a blocked gate or a failed invariant fails the run; Silver and
Gold are then exactly as they were before it.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb

from skypoints import control
from skypoints.config import Config
from skypoints.dq import invariants
from skypoints.dq.gate import GateBlocked, GateResult, record_cross_results, run_member_gate, run_redemption_gate
from skypoints.ingest.bronze import load_member_file, load_redemption_file
from skypoints.ingest.flat_file import FileRejected, parse_member_file
from skypoints.ingest.json_feed import parse_redemption_file
from skypoints.transform.publish_gold import TableStat, publish_gold, record_stat
from skypoints.transform.redemptions import merge_redemptions
from skypoints.transform.scd2 import merge_member_history
from skypoints.transform.stage import stage_members


class InvariantFailed(Exception):
    def __init__(self, failures: dict[str, int]) -> None:
        super().__init__("; ".join(f"{name} ({count} rows)" for name, count in failures.items()))
        self.failures = failures


@dataclass
class FeedCounts:
    received: int = 0
    loaded: int = 0
    rejected: int = 0
    held: int = 0


@dataclass
class RunResult:
    run_id: str
    status: str = "RUNNING"
    summary_status: str = "OK"
    feeds: dict[str, FeedCounts] = field(default_factory=lambda: {"MEMBER": FeedCounts(), "REDEMPTION": FeedCounts()})
    feed_dates: list[date] = field(default_factory=list)
    new_versions: int = 0
    members_moved: int = 0
    skipped_files: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    table_stats: list[TableStat] = field(default_factory=list)
    error: str | None = None


def _load_members(con, config, run_id, paths, feed_date, result) -> None:
    for path in paths:
        file_id, duplicate = control.register_file(con, run_id, "MEMBER", path)
        if duplicate:
            result.skipped_files.append(path.name)
            continue
        try:
            parsed = parse_member_file(path, config.member_layout, feed_date)
        except FileRejected as err:
            control.update_file(con, file_id, "FAILED", detail=str(err))
            raise
        load_member_file(con, parsed, run_id)
        result.warnings += [f"{path.name}: {w}" for w in parsed.warnings]
        result.feed_dates.append(parsed.feed_date)
        control.update_file(con, file_id, "LOADED", parsed.feed_date, parsed.detail_rows, parsed.expected_rows)


def _load_redemptions(con, run_id, paths, feed_date, result) -> None:
    for path in paths:
        file_id, duplicate = control.register_file(con, run_id, "REDEMPTION", path)
        if duplicate:
            result.skipped_files.append(path.name)
            continue
        try:
            parsed = parse_redemption_file(path, feed_date)
        except FileRejected as err:
            control.update_file(con, file_id, "FAILED", detail=str(err))
            raise
        received = load_redemption_file(con, parsed, run_id)
        result.feed_dates.append(parsed.feed_date)
        control.update_file(con, file_id, "LOADED", parsed.feed_date, received)


def _counts(gate: GateResult) -> FeedCounts:
    return FeedCounts(gate.received, gate.received - gate.rejected - gate.held, gate.rejected, gate.held)


def _reconcile(con: duckdb.DuckDBPyConnection, run_id: str, result: RunResult) -> None:
    """DQ-25: received (file registry) = loaded + rejected + held, from independent sources."""
    registered = con.execute(
        "SELECT coalesce(sum(ROWS_RECEIVED), 0) FROM CTL.FILE_REGISTRY "
        "WHERE RUN_ID = $r AND FEED_TYPE = 'MEMBER' AND STATUS = 'LOADED'",
        {"r": run_id},
    ).fetchone()[0]
    rejects = con.execute(
        "SELECT count(*) FROM SILVER.REJECTS WHERE RUN_ID = $r AND FEED_TYPE = 'MEMBER' AND REASON_CODE <> 'DQ-11'",
        {"r": run_id},
    ).fetchone()[0]
    m = result.feeds["MEMBER"]
    if registered != m.loaded + rejects + m.held:
        raise InvariantFailed(
            {"DQ-25 received = loaded + rejected + held": abs(registered - m.loaded - rejects - m.held)}
        )


def _table_stat(con, run_id, table, before, inserted, updated) -> TableStat:
    after = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    stat = TableStat(table, None, before, inserted, updated, 0, after)
    record_stat(con, run_id, stat)
    return stat


def _publish(con: duckdb.DuckDBPyConnection, config: Config, run_id: str, result: RunResult) -> None:
    history_before = con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY").fetchone()[0]
    redemptions_before = con.execute("SELECT count(*) FROM SILVER.REDEMPTION").fetchone()[0]

    merge = merge_member_history(con, run_id, config)
    result.new_versions = merge.inserted
    touched = merge_redemptions(con, run_id, config)
    redemptions_after = con.execute("SELECT count(*) FROM SILVER.REDEMPTION").fetchone()[0]
    new_txns = redemptions_after - redemptions_before
    result.table_stats = [
        _table_stat(con, run_id, "SILVER.MEMBER_HISTORY", history_before, merge.inserted, merge.closed),
        _table_stat(con, run_id, "SILVER.REDEMPTION", redemptions_before, new_txns, touched - new_txns),
        *publish_gold(con, run_id, config),
    ]
    record_cross_results(con, run_id, config)
    result.members_moved = con.execute(
        "SELECT count(*) FROM SILVER.MEMBER_HISTORY n JOIN SILVER.MEMBER_HISTORY o "
        "ON o.MEMBER_ID = n.MEMBER_ID AND o.VALID_TO = n.VALID_FROM "
        "WHERE n.LAST_RUN_ID = $r AND o.COUNTRY_CODE <> n.COUNTRY_CODE",
        {"r": run_id},
    ).fetchone()[0]
    failures = invariants.check_invariants(con, config)
    if failures:
        raise InvariantFailed(failures)
    _reconcile(con, run_id, result)


def _summary_status(con: duckdb.DuckDBPyConnection, run_id: str, result: RunResult) -> str:
    if result.status != "SUCCEEDED":
        return "CRITICAL"
    warned = con.execute(
        "SELECT count(*) FROM CTL.DQ_RESULTS WHERE RUN_ID = $r AND FAILED_ROWS > 0", {"r": run_id}
    ).fetchone()[0]
    issues = any(f.rejected or f.held for f in result.feeds.values())
    return "WARN" if warned or issues or result.skipped_files or result.warnings else "OK"


def _finish(con: duckdb.DuckDBPyConnection, run_id: str, result: RunResult) -> None:
    result.summary_status = _summary_status(con, run_id, result)
    feeds = result.feeds.values()
    con.execute(
        "UPDATE CTL.PIPELINE_RUN SET STATUS = $status, SUMMARY_STATUS = $summary, FROM_FEED_DATE = $from, "
        "TO_FEED_DATE = $to, ROWS_RECEIVED = $received, ROWS_LOADED = $loaded, ROWS_REJECTED = $rejected, "
        "ROWS_HELD = $held, NEW_VERSIONS = $versions, MEMBERS_MOVED = $moved, ENDED_AT = current_timestamp, "
        "ERROR_MESSAGE = $error WHERE RUN_ID = $run",
        {
            "status": result.status,
            "summary": result.summary_status,
            "from": min(result.feed_dates, default=None),
            "to": max(result.feed_dates, default=None),
            "received": sum(f.received for f in feeds),
            "loaded": sum(f.loaded for f in feeds),
            "rejected": sum(f.rejected for f in feeds),
            "held": sum(f.held for f in feeds),
            "versions": result.new_versions,
            "moved": result.members_moved,
            "error": result.error,
            "run": run_id,
        },
    )


def run(
    con: duckdb.DuckDBPyConnection,
    config: Config,
    members: Sequence[Path] = (),
    redemptions: Sequence[Path] = (),
    feed_date: date | None = None,
) -> RunResult:
    """Run the pipeline over the given files (one or more days); returns what happened."""
    run_id = control.next_run_id(con)
    control.start_run(con, run_id)
    result = RunResult(run_id)
    try:
        _load_members(con, config, run_id, [Path(p) for p in members], feed_date, result)
        _load_redemptions(con, run_id, [Path(p) for p in redemptions], feed_date, result)
        stage_members(con, run_id, config)
        try:
            member_gate = run_member_gate(con, run_id, config)
        except FileRejected as err:
            control.fail_loaded_files(con, run_id, "MEMBER", str(err))
            raise
        result.feeds["MEMBER"] = _counts(member_gate)
        redemption_gate = run_redemption_gate(con, run_id, config)
        result.feeds["REDEMPTION"] = _counts(redemption_gate)
        result.warnings += member_gate.warnings + redemption_gate.warnings

        con.execute("BEGIN TRANSACTION")
        try:
            _publish(con, config, run_id, result)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        result.status = "SUCCEEDED"
    except (FileRejected, GateBlocked, InvariantFailed) as err:
        result.status, result.error = "FAILED", str(err)
    except Exception as err:  # unexpected: record it, then let it surface
        result.status, result.error = "FAILED", f"{type(err).__name__}: {err}"
        _finish(con, run_id, result)
        raise
    _finish(con, run_id, result)
    return result
