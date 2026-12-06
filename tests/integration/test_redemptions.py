"""FR-2, FR-8, FR-9: redemption feed → Bronze → flattened Silver table → joined to members."""

import json
from datetime import date

import pytest

from skypoints.dq.gate import record_cross_results, run_redemption_gate
from skypoints.ingest.bronze import load_redemption_file
from skypoints.ingest.json_feed import parse_redemption_file
from skypoints.transform.redemptions import merge_redemptions
from tests.helpers import file_name, member_file, member_line, rows, run_and_publish

D1, D2 = date(2024, 1, 15), date(2024, 1, 16)


def txn(txn_id="RX1", txn_date="20240110", partner="AeroLink", miles=1000, status="PENDING"):
    return {"txn_id": txn_id, "txn_date": txn_date, "partner": partner, "miles_redeemed": miles, "status": status}


def member_obj(member_id="223457", feed_date="20240115", *txns):
    return {"member_id": member_id, "feed_date": feed_date, "redemptions": list(txns)}


@pytest.fixture
def redeem(con, config, write_file):
    counter = {"n": 0}

    def _redeem(feed_date: date, *objects, raw: str | None = None):
        counter["n"] += 1
        run_id = f"J{counter['n']}"
        text = raw if raw is not None else "\n".join(json.dumps(o) for o in objects) + "\n"
        path = write_file(file_name(feed_date, "redemptions", "ndjson"), text)
        load_redemption_file(con, parse_redemption_file(path), run_id)
        gate = run_redemption_gate(con, run_id, config)
        merged = merge_redemptions(con, run_id, config)
        record_cross_results(con, run_id, config)
        return gate, merged

    return _redeem


@pytest.fixture
def members(con, config, write_file):
    def _members(feed_date: date, *lines: str, run_id: str):
        path = write_file(file_name(feed_date), member_file(*lines))
        run_and_publish(con, config, [path], run_id)

    return _members


def redemptions(con):
    return rows(
        con, "SELECT TXN_ID, MEMBER_ID, TXN_DATE, MILES_REDEEMED, STATUS FROM SILVER.REDEMPTION ORDER BY TXN_ID"
    )


def failed(con, rule_id, severity=None):
    sql = "SELECT coalesce(sum(FAILED_ROWS), 0) FROM CTL.DQ_RESULTS WHERE RULE_ID = $r"
    params = {"r": rule_id}
    if severity:
        sql += " AND SEVERITY = $s"
        params["s"] = severity
    return con.execute(sql, params).fetchone()[0]


def test_fr8_sample_feed_flattens_into_two_transactions(con, config, fixtures, redeem):
    redeem(D1, raw=(fixtures / "redemptions_20240115_09000000.json").read_text())
    assert con.execute("SELECT count(*) FROM BRONZE.REDEMPTION_RAW").fetchone() == (1,)
    assert [tuple(r.values()) for r in redemptions(con)] == [
        ("RX10091", "223457", date(2024, 1, 10), 12000, "COMPLETED"),
        ("RX10092", "223457", date(2024, 1, 13), 5000, "PENDING"),
    ]


def test_fr8_status_update_on_a_later_day_replaces_the_row(con, redeem):
    redeem(D1, member_obj("223457", "20240115", txn(status="PENDING")))
    redeem(D2, member_obj("223457", "20240116", txn(status="COMPLETED")))
    assert [(r["TXN_ID"], r["STATUS"]) for r in redemptions(con)] == [("RX1", "COMPLETED")]


def test_dq35_completed_not_reverted_to_pending(con, redeem):
    redeem(D1, member_obj("223457", "20240115", txn(status="COMPLETED")))
    redeem(D2, member_obj("223457", "20240116", txn(status="PENDING")))
    assert redemptions(con)[0]["STATUS"] == "COMPLETED"
    assert failed(con, "DQ-35") == 1


def test_fr8_member_without_redemptions_gives_no_rows_and_no_reject(con, redeem):
    gate, _ = redeem(
        D1,
        {"member_id": "223457", "feed_date": "20240115", "redemptions": []},
        {"member_id": "1", "feed_date": "20240115"},
    )
    assert redemptions(con) == []
    assert gate.rejected == 0


def test_fr2_malformed_line_is_rejected_and_the_rest_loads(con, redeem):
    text = (
        json.dumps(member_obj("1", "20240115", txn("RX1")))
        + "\n{oops\n"
        + json.dumps(member_obj("2", "20240115", txn("RX2")))
        + "\n"
    )
    gate, _ = redeem(D1, raw=text)
    assert [r["TXN_ID"] for r in redemptions(con)] == ["RX1", "RX2"]
    assert con.execute("SELECT REASON_CODE, RAW_RECORD, SOURCE_LINE_NO FROM SILVER.REJECTS").fetchall() == [
        ("DQ-20", "{oops", 2)
    ]
    assert (gate.received, gate.rejected) == (3, 1)


@pytest.mark.parametrize(
    ("obj", "rule_id", "severity"),
    [
        (
            member_obj("223457", "20240115", {"txn_date": "20240110", "miles_redeemed": 5, "status": "PENDING"}),
            "DQ-20",
            "REJECT",
        ),
        (member_obj(None, "20240115", txn()), "DQ-20", "REJECT"),
        (member_obj("223457", "20240115", txn(miles=-5)), "DQ-21", "REJECT"),
        (member_obj("223457", "20240115", txn(miles="12x")), "DQ-21", "REJECT"),
        (member_obj("223457", "20240115", txn(txn_date="2024-01-10")), "DQ-21", "REJECT"),
        (member_obj("223457", "20240114", txn()), "DQ-34", "REJECT"),
        (member_obj("223457", "20240115", txn(status="WEIRD")), "DQ-21", "WARN"),
        (member_obj("223457", "20240115", txn(txn_date="20240120")), "DQ-23", "WARN"),
    ],
)
def test_dq_redemption_rule_matrix(con, redeem, obj, rule_id, severity):
    redeem(D1, obj)
    (reason, warnings) = con.execute("SELECT DQ_REJECT_REASON, DQ_WARNINGS FROM SILVER.V_REDEMPTION_FLAT").fetchone()
    if severity == "REJECT":
        assert (reason, warnings) == (rule_id, [])
        assert con.execute("SELECT REASON_CODE, FEED_TYPE FROM SILVER.REJECTS").fetchall() == [(rule_id, "REDEMPTION")]
    else:
        assert (reason, warnings) == (None, [rule_id])


def test_dq22_duplicate_txn_in_one_feed_is_counted_and_latest_line_wins(con, redeem):
    redeem(
        D1,
        member_obj("223457", "20240115", txn(status="PENDING")),
        member_obj("223457", "20240115", txn(status="COMPLETED")),
    )
    assert redemptions(con)[0]["STATUS"] == "COMPLETED"
    assert failed(con, "DQ-22") == 1


def test_fr9_redemption_joins_current_member_and_country_at_transaction(con, members, redeem):
    members(D1, member_line(country="USA", last_flight="20240101"), run_id="M1")
    members(D2, member_line(country="IND", last_flight="20240115"), run_id="M2")
    redeem(
        D2,
        member_obj("223457", "20240116", txn("RX1", "20240110"), txn("RX2", "20240116")),
        member_obj("999999", "20240116", txn("RX3")),
    )
    joined = rows(
        con, "SELECT TXN_ID, COUNTRY_CODE, COUNTRY_AT_TXN, IS_ORPHAN FROM GOLD.VW_MEMBER_REDEMPTIONS ORDER BY TXN_ID"
    )
    assert joined == [
        dict(TXN_ID="RX1", COUNTRY_CODE="IND", COUNTRY_AT_TXN="USA", IS_ORPHAN=False),
        dict(TXN_ID="RX2", COUNTRY_CODE="IND", COUNTRY_AT_TXN="IND", IS_ORPHAN=False),
        dict(TXN_ID="RX3", COUNTRY_CODE=None, COUNTRY_AT_TXN=None, IS_ORPHAN=True),
    ]
    assert failed(con, "DQ-24") == 1


def test_dq37_redemption_before_enrollment_warns(con, members, redeem):
    members(D1, member_line(enrolled="20240105", last_flight="20240106"), run_id="M1")
    redeem(D1, member_obj("223457", "20240115", txn(txn_date="20240101")))
    assert failed(con, "DQ-37") == 1
