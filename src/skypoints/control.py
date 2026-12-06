"""Control tables: run ids, run audit and the file registry (FR-13, FR-14)."""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import duckdb


def next_run_id(con: duckdb.DuckDBPyConnection) -> str:
    n = con.execute("SELECT count(*) + 1 FROM CTL.PIPELINE_RUN").fetchone()[0]
    return f"RUN-{n:04d}"


def start_run(con: duckdb.DuckDBPyConnection, run_id: str) -> None:
    con.execute(
        "INSERT INTO CTL.PIPELINE_RUN (RUN_ID, STATUS, STARTED_AT) VALUES ($r, 'RUNNING', current_timestamp)",
        {"r": run_id},
    )


def checksum(path: Path) -> str:
    return hashlib.md5(path.read_bytes(), usedforsecurity=False).hexdigest()


def register_file(con: duckdb.DuckDBPyConnection, run_id: str, feed_type: str, path: Path) -> tuple[str, bool]:
    """Registers the file; returns (file id, is_duplicate). A duplicate has the checksum of a loaded file."""
    digest = checksum(path)
    duplicate = con.execute(
        "SELECT FILE_NAME FROM CTL.FILE_REGISTRY WHERE FEED_TYPE = $f AND CHECKSUM = $c AND STATUS = 'LOADED'",
        {"f": feed_type, "c": digest},
    ).fetchone()
    file_id = f"{run_id}:{feed_type}:{path.name}"
    con.execute(
        "INSERT INTO CTL.FILE_REGISTRY (FILE_ID, FEED_TYPE, FILE_NAME, FILE_SIZE, CHECKSUM, STATUS, DETAIL, RUN_ID, "
        "REGISTERED_AT) VALUES ($id, $f, $name, $size, $c, $status, $detail, $run, current_timestamp)",
        {
            "id": file_id,
            "f": feed_type,
            "name": path.name,
            "size": path.stat().st_size,
            "c": digest,
            "status": "DUPLICATE" if duplicate else "REGISTERED",
            "detail": f"DQ-28: same content as {duplicate[0]}" if duplicate else None,
            "run": run_id,
        },
    )
    return file_id, duplicate is not None


def update_file(
    con: duckdb.DuckDBPyConnection,
    file_id: str,
    status: str,
    feed_date: date | None = None,
    rows: int | None = None,
    expected: int | None = None,
    detail: str | None = None,
) -> None:
    con.execute(
        "UPDATE CTL.FILE_REGISTRY SET STATUS = $s, FEED_DATE = coalesce($d, FEED_DATE), "
        "ROWS_RECEIVED = coalesce($n, ROWS_RECEIVED), EXPECTED_ROWS = coalesce($e, EXPECTED_ROWS), "
        "DETAIL = coalesce($detail, DETAIL) WHERE FILE_ID = $id",
        {"s": status, "d": feed_date, "n": rows, "e": expected, "detail": detail, "id": file_id},
    )


def fail_loaded_files(con: duckdb.DuckDBPyConnection, run_id: str, feed_type: str, detail: str) -> None:
    con.execute(
        "UPDATE CTL.FILE_REGISTRY SET STATUS = 'FAILED', DETAIL = $d "
        "WHERE RUN_ID = $r AND FEED_TYPE = $f AND STATUS = 'LOADED'",
        {"d": detail, "r": run_id, "f": feed_type},
    )
