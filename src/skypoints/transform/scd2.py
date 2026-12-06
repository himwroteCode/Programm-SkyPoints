"""Silver step: SCD2 MERGE of the staged members into SILVER.MEMBER_HISTORY (FR-6)."""

from __future__ import annotations

from dataclasses import dataclass

import duckdb

from skypoints.config import Config
from skypoints.db import run_file


@dataclass(frozen=True)
class MergeResult:
    inserted: int  # new versions
    closed: int  # versions closed because a newer one arrived


def merge_member_history(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> MergeResult:
    run_file(con, "40_merge_silver.sql", config, {"run_id": run_id})
    inserted, closed = con.execute(
        "SELECT count(*) FILTER (WHERE LAST_RUN_ID = $r), count(*) FILTER (WHERE CLOSED_BY_RUN_ID = $r) "
        "FROM SILVER.MEMBER_HISTORY",
        {"r": run_id},
    ).fetchone()
    return MergeResult(inserted, closed)
