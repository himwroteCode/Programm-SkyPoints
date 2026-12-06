"""Writes parsed files to the Bronze tables (local stand-in for COPY INTO)."""

from __future__ import annotations

import duckdb

from skypoints.ingest.flat_file import ParsedFile
from skypoints.ingest.json_feed import ParsedJson

MEMBER_COLUMNS = (
    "MEMBER_NAME",
    "MEMBER_ID",
    "ENROLLMENT_DATE",
    "LAST_FLIGHT_DATE",
    "TIER_CODE",
    "AGENT_NAME",
    "STATE",
    "COUNTRY",
    "POST_CODE",
    "DOB",
    "IS_ACTIVE",
)


def load_member_file(con: duckdb.DuckDBPyConnection, parsed: ParsedFile, run_id: str) -> int:
    """Insert every line of the file; returns the number of detail rows received."""
    columns = ("RUN_ID", "SOURCE_FILE", "SOURCE_LINE_NO", "FEED_DATE", "RECORD_TYPE", "RAW_LINE", "FIELD_COUNT")
    columns += MEMBER_COLUMNS
    rows = [
        (
            run_id,
            parsed.source_file,
            r.line_no,
            parsed.feed_date,
            r.record_type,
            r.raw_line,
            r.field_count,
            *(r.values.get(c) for c in MEMBER_COLUMNS),
        )
        for r in parsed.rows
    ]
    placeholders = ", ".join("?" for _ in columns)
    con.executemany(
        f"INSERT INTO BRONZE.MEMBER_PROFILE_RAW ({', '.join(columns)}) VALUES ({placeholders})",
        rows,
    )
    return parsed.detail_rows


def load_redemption_file(con: duckdb.DuckDBPyConnection, parsed: ParsedJson, run_id: str) -> int:
    """Insert one Bronze row per member object; returns the number of objects received."""
    con.executemany(
        "INSERT INTO BRONZE.REDEMPTION_RAW (RUN_ID, SOURCE_FILE, SOURCE_LINE_NO, FEED_DATE, PAYLOAD, RAW_TEXT) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        [(run_id, parsed.source_file, r.line_no, parsed.feed_date, r.payload, r.raw_text) for r in parsed.rows],
    )
    return len(parsed.rows)
