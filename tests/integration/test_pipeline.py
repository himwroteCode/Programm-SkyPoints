"""FR-10, FR-13, FR-14: one run end to end, with run audit, file registry, idempotency and failure handling."""

import shutil
from datetime import date

import pytest

from skypoints import pipeline
from skypoints.dq import invariants
from tests.helpers import file_name, member_file, member_line, rows

D1, D2 = date(2024, 1, 15), date(2024, 1, 16)


@pytest.fixture
def sample(fixtures):
    return fixtures / "members_20240115_09000000.txt", fixtures / "redemptions_20240115_09000000.json"


def test_fr10_sample_run_succeeds_and_reconciles(con, config, sample):
    members, redemptions = sample
    result = pipeline.run(con, config, members=[members], redemptions=[redemptions])
    assert result.status == "SUCCEEDED"
    assert result.summary_status == "WARN"  # DQ-5 warnings on 22345 and 2256
    m = result.feeds["MEMBER"]
    assert (m.received, m.loaded, m.rejected, m.held) == (5, 5, 0, 0)
    r = result.feeds["REDEMPTION"]
    assert (r.received, r.loaded, r.rejected) == (2, 2, 0)
    assert result.new_versions == 5
    run = rows(con, "SELECT STATUS, SUMMARY_STATUS, ROWS_RECEIVED, ROWS_LOADED FROM CTL.PIPELINE_RUN")
    assert run == [dict(STATUS="SUCCEEDED", SUMMARY_STATUS="WARN", ROWS_RECEIVED=7, ROWS_LOADED=7)]


def test_fr14_same_file_again_is_skipped_as_duplicate_even_under_a_new_name(con, config, sample, tmp_path):
    members, _ = sample
    pipeline.run(con, config, members=[members])
    renamed = tmp_path / "members_20240115_10000000.txt"
    shutil.copy(members, renamed)
    second = pipeline.run(con, config, members=[renamed])
    assert second.status == "SUCCEEDED"
    assert second.feeds["MEMBER"].received == 0
    assert second.skipped_files == ["members_20240115_10000000.txt"]
    assert con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY").fetchone() == (5,)
    statuses = con.execute("SELECT FILE_NAME, STATUS FROM CTL.FILE_REGISTRY ORDER BY REGISTERED_AT").fetchall()
    assert statuses == [("members_20240115_09000000.txt", "LOADED"), ("members_20240115_10000000.txt", "DUPLICATE")]


def test_fr13_file_level_failure_fails_the_run_and_publishes_nothing(con, config, write_file):
    bad = write_file(file_name(D1), "|H|Member_Name|Country\n|D|Elena|USA\n")
    result = pipeline.run(con, config, members=[bad])
    assert result.status == "FAILED"
    assert "DQ-13" in result.error
    assert con.execute("SELECT STATUS FROM CTL.FILE_REGISTRY").fetchall() == [("FAILED",)]
    assert con.execute("SELECT STATUS, ERROR_MESSAGE LIKE '%DQ-13%' FROM CTL.PIPELINE_RUN").fetchall() == [
        ("FAILED", True)
    ]
    assert con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY").fetchone() == (0,)


def test_dq29_blocked_gate_leaves_silver_and_gold_untouched(con, config, write_file):
    lines = [member_line(member_id=f"{100000 + i}") for i in range(980)]
    lines += [member_line(member_id=f"{200000 + i}", country="XX") for i in range(20)]
    result = pipeline.run(con, config, members=[write_file(file_name(D1), member_file(*lines))])
    assert (result.status, result.summary_status) == ("FAILED", "CRITICAL")
    assert "DQ-29" in result.error
    assert con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY").fetchone() == (0,)
    assert con.execute("SELECT count(*) FROM SILVER.REJECTS").fetchone() == (20,)  # kept for follow-up


def test_dq39_failed_invariant_rolls_back_silver_and_gold(con, config, write_file, monkeypatch):
    pipeline.run(con, config, members=[write_file(file_name(D1), member_file(member_line(country="USA")))])
    monkeypatch.setattr(invariants, "check_invariants", lambda *a, **k: {"DQ-39 every table's flow balances": 1})
    result = pipeline.run(
        con,
        config,
        members=[write_file(file_name(D2), member_file(member_line(country="IND", last_flight="20240110")))],
    )
    assert result.status == "FAILED"
    assert "DQ-39" in result.error
    assert con.execute("SELECT COUNTRY_CODE FROM SILVER.V_MEMBER_CURRENT").fetchall() == [("USA",)]
    assert con.execute("SELECT count(*) FROM GOLD.TABLE_USA").fetchone() == (1,)
    assert con.execute("SELECT count(*) FROM GOLD.TABLE_INDIA").fetchone() == (0,)


def test_fr10_moves_are_counted_in_the_run_result(con, config, write_file):
    pipeline.run(
        con,
        config,
        members=[write_file(file_name(D1), member_file(member_line(country="USA", last_flight="20240101")))],
    )
    result = pipeline.run(
        con,
        config,
        members=[write_file(file_name(D2), member_file(member_line(country="IND", last_flight="20240110")))],
    )
    assert (result.new_versions, result.members_moved) == (1, 1)


def test_fr12_feed_date_override_for_files_without_a_dated_name(con, config, write_file):
    path = write_file("export.txt", member_file(member_line()))
    result = pipeline.run(con, config, members=[path], feed_date=date(2024, 2, 1))
    assert result.status == "SUCCEEDED"
    assert con.execute("SELECT VALID_FROM FROM SILVER.MEMBER_HISTORY").fetchone() == (date(2024, 2, 1),)


def test_fr13_run_ids_are_sequential(con, config, write_file):
    first = pipeline.run(con, config, members=[write_file(file_name(D1), member_file(member_line()))])
    second = pipeline.run(con, config, members=[write_file(file_name(D2), member_file(member_line(tier="PLT")))])
    assert (first.run_id, second.run_id) == ("RUN-0001", "RUN-0002")
