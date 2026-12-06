"""Rule matrix: each bad row fires exactly its own rule, and the clean sample fires none (§7, §10)."""

from datetime import date

import pytest

from skypoints.dq.gate import GateBlocked, run_member_gate
from skypoints.ingest.bronze import load_member_file
from skypoints.ingest.flat_file import FileRejected, parse_member_file
from skypoints.transform.stage import stage_members
from tests.helpers import file_name, member_file, member_line

FEED = date(2024, 1, 15)


@pytest.fixture
def gate(con, config, write_file):
    def _gate(*lines: str, run_id: str = "R1", raw: str | None = None):
        path = write_file(file_name(FEED), raw if raw is not None else member_file(*lines))
        load_member_file(con, parse_member_file(path, config.member_layout), run_id)
        stage_members(con, run_id, config)
        return run_member_gate(con, run_id, config)

    return _gate


def outcomes(con) -> list[tuple]:
    return con.execute("SELECT DQ_REJECT_REASON, DQ_WARNINGS FROM SILVER.STG_MEMBER ORDER BY SOURCE_LINE_NO").fetchall()


MATRIX = [
    ("DQ-1", "REJECT", dict(name="  ")),
    ("DQ-2", "REJECT", dict(member_id="")),
    ("DQ-3", "REJECT", dict(enrolled="20211313")),
    ("DQ-3", "REJECT", dict(enrolled="")),
    ("DQ-4", "REJECT", dict(name="x" * 256)),
    ("DQ-9", "REJECT", dict(country="XX")),
    ("DQ-9", "REJECT", dict(country="")),
    ("DQ-4", "WARN", dict(agent="a" * 256)),
    ("DQ-5", "WARN", dict(member_id="2256")),
    ("DQ-5", "WARN", dict(member_id="22345A")),
    ("DQ-10", "WARN", dict(dob="3051985")),
    ("DQ-10", "WARN", dict(dob="xx051985")),
    ("DQ-10", "WARN", dict(last_flight="2012-10-13")),
    ("DQ-15", "WARN", dict(last_flight="20240301")),
    ("DQ-15", "WARN", dict(dob="01012012")),
    ("DQ-16", "WARN", dict(dob="01011890")),
    ("DQ-17", "WARN", dict(tier="XYZ")),
    ("DQ-18", "WARN", dict(active="Q")),
]


@pytest.mark.parametrize(
    ("rule_id", "severity", "fields"), MATRIX, ids=[f"{r}-{s}-{i}" for i, (r, s, _) in enumerate(MATRIX)]
)
def test_dq_rule_matrix_fires_only_its_own_rule(gate, con, rule_id, severity, fields):
    gate(member_line(**fields))
    ((reason, warnings),) = outcomes(con)
    if severity == "REJECT":
        assert (reason, warnings) == (rule_id, [])
    else:
        assert (reason, warnings) == (None, [rule_id])


def test_dq14_short_row_is_rejected_for_field_count(gate, con):
    gate(raw=member_file("|D|Elena|223457|20101012"))
    assert outcomes(con) == [("DQ-14", [])]


def test_dq_clean_sample_only_warns_on_short_member_ids(gate, con, fixtures):
    result = gate(raw=(fixtures / "members_20240115_09000000.txt").read_text())
    rows = con.execute(
        "SELECT MEMBER_ID, DQ_REJECT_REASON, DQ_WARNINGS FROM SILVER.STG_MEMBER ORDER BY SOURCE_LINE_NO"
    ).fetchall()
    assert rows == [
        ("223457", None, []),
        ("223458", None, []),
        ("223459", None, []),
        ("22345", None, ["DQ-5"]),
        ("2256", None, ["DQ-5"]),
    ]
    assert (result.received, result.rejected, result.held) == (5, 0, 0)


def test_dq4_optional_value_too_long_is_loaded_as_null(gate, con):
    gate(member_line(agent="a" * 256))
    assert con.execute("SELECT AGENT_NAME FROM SILVER.STG_MEMBER").fetchone() == (None,)


def test_fr15_rejected_rows_land_in_rejects_with_rule_class_and_raw_record(gate, con):
    bad = member_line(member_id="555555", country="XX")
    result = gate(member_line(), bad)
    assert (result.received, result.rejected) == (2, 1)
    rows = con.execute(
        "SELECT FEED_TYPE, RECORD_KEY, REASON_CODE, SEVERITY, REJECT_CLASS, RAW_RECORD, SOURCE_LINE_NO, RUN_ID "
        "FROM SILVER.REJECTS"
    ).fetchall()
    assert rows == [("MEMBER", "555555", "DQ-9", "REJECT", "AUTO_RETRY", bad, 3, "R1")]


def test_dq11_unknown_record_type_line_is_rejected(gate, con):
    gate(raw=member_file(member_line(), "|X|garbage"))
    assert con.execute("SELECT REASON_CODE, RAW_RECORD FROM SILVER.REJECTS").fetchall() == [("DQ-11", "|X|garbage")]


def test_dq_results_count_failures_per_rule(gate, con):
    gate(member_line(), member_line(member_id="2256"), member_line(member_id="999999", country="XX"))
    results = dict(
        con.execute("SELECT RULE_ID || '/' || SEVERITY, FAILED_ROWS FROM CTL.DQ_RESULTS WHERE RUN_ID = 'R1'").fetchall()
    )
    assert results["DQ-5/WARN"] == 1
    assert results["DQ-9/REJECT"] == 1
    assert results["DQ-1/REJECT"] == 0


def test_dq7_duplicate_member_in_one_file_is_counted(gate, con):
    gate(member_line(), member_line(last_flight="20130101"))
    assert _failed(con, "DQ-7") == 1


def test_dq8_same_member_id_with_two_names_is_counted(gate, con):
    gate(member_line(name="Elena"), member_line(name="Elina"))
    assert _failed(con, "DQ-8") == 1


def test_dq31_same_name_and_dob_under_two_ids_warns(gate, con):
    gate(member_line(member_id="100001"), member_line(member_id="100002"))
    assert _failed(con, "DQ-31") == 1


def test_dq32_ddmm_file_fails(gate):
    with pytest.raises(FileRejected) as err:
        gate(member_line(dob="25121985"), member_line(member_id="2", dob="03051985"))
    assert err.value.rule_id == "DQ-32"


def test_fr15_one_bad_row_in_a_thousand_passes_the_gate(gate):
    lines = [member_line(member_id=f"{100000 + i}") for i in range(999)] + [member_line(country="XX")]
    assert gate(*lines).rejected == 1


def test_dq29_reject_rate_above_hard_limit_blocks_the_run(gate):
    lines = [member_line(member_id=f"{100000 + i}") for i in range(980)]
    lines += [member_line(member_id=f"{200000 + i}", country="XX") for i in range(20)]
    with pytest.raises(GateBlocked) as err:
        gate(*lines)
    assert err.value.rule_id == "DQ-29"


def _failed(con, rule_id: str) -> int:
    return con.execute("SELECT sum(FAILED_ROWS) FROM CTL.DQ_RESULTS WHERE RULE_ID = $r", {"r": rule_id}).fetchone()[0]
