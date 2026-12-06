"""Small builders shared by the integration tests."""

from __future__ import annotations

from datetime import date

HEADER = "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active"


def member_line(
    name: str = "Elena",
    member_id: str = "223457",
    enrolled: str = "20101012",
    last_flight: str = "20121013",
    tier: str = "GLD",
    agent: str = "Sam",
    state: str = "CA",
    country: str = "USA",
    dob: str = "03051985",
    active: str = "A",
) -> str:
    return f"|D|{name}|{member_id}|{enrolled}|{last_flight}|{tier}|{agent}|{state}|{country}|{dob}|{active}"


def member_file(*lines: str) -> str:
    return "\n".join([HEADER, *lines]) + "\n"


def file_name(feed_date: date, prefix: str = "members", ext: str = "txt") -> str:
    return f"{prefix}_{feed_date:%Y%m%d}_09000000.{ext}"


def run_members(con, config, files, run_id: str):
    """Bronze → staging → DQ gate → SCD2 MERGE for one run over one or more member files."""
    from skypoints.dq.gate import run_member_gate
    from skypoints.ingest.bronze import load_member_file
    from skypoints.ingest.flat_file import parse_member_file
    from skypoints.transform.scd2 import merge_member_history
    from skypoints.transform.stage import stage_members

    for path in files:
        load_member_file(con, parse_member_file(path, config.member_layout), run_id)
    stage_members(con, run_id, config)
    run_member_gate(con, run_id, config)
    return merge_member_history(con, run_id, config)


def rows(con, sql: str, params=None) -> list[dict]:
    cur = con.execute(sql, params or {})
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def run_and_publish(con, config, files, run_id: str):
    """run_members + Gold publish + ageing refresh, then every invariant must hold."""
    from skypoints.dq.invariants import check_invariants
    from skypoints.transform.publish_gold import publish_gold

    merge = run_members(con, config, files, run_id)
    stats = publish_gold(con, run_id, config)
    failures = check_invariants(con, config)
    assert failures == {}, failures
    return merge, stats
