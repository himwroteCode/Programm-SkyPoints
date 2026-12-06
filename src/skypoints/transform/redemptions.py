"""Silver step: MERGE the run's flattened redemptions into SILVER.REDEMPTION (FR-8)."""

from __future__ import annotations

import duckdb

from skypoints.config import Config
from skypoints.db import run_file


def merge_redemptions(con: duckdb.DuckDBPyConnection, run_id: str, config: Config) -> int:
    """Returns the number of transactions inserted or updated by this run."""
    run_file(con, "60_redemptions.sql", config, {"run_id": run_id})
    return con.execute("SELECT count(*) FROM SILVER.REDEMPTION WHERE LAST_RUN_ID = $r", {"r": run_id}).fetchone()[0]
