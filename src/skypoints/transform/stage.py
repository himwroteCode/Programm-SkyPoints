"""Staging step: Bronze → SILVER.STG_MEMBER through the cleansing view."""

from __future__ import annotations

import duckdb

from skypoints.config import Config
from skypoints.db import run_file


def stage_members(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> int:
    """Refill the staging table with the run's member rows; returns the number of rows staged."""
    con.execute("BEGIN TRANSACTION")
    try:
        run_file(con, "25_stage_members.sql", config, {"run_id": run_id})
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return con.execute("SELECT count(*) FROM SILVER.STG_MEMBER").fetchone()[0]
