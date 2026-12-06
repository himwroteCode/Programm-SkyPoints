"""FR-7: latest-wins split into the Gold country tables; FR-21 ageing refresh; DQ-36/38/39."""

from datetime import date

import pytest

from skypoints.dq.invariants import check_invariants
from tests.helpers import file_name, member_file, member_line, rows, run_and_publish

D1, D2 = date(2024, 1, 15), date(2024, 1, 16)
TABLES = ["TABLE_USA", "TABLE_INDIA", "TABLE_PHILIPPINES", "TABLE_CANADA", "TABLE_AUSTRALIA"]


@pytest.fixture
def publish(con, config, write_file):
    counter = {"n": 0}

    def _publish(feed_date: date, *lines: str, raw: str | None = None):
        counter["n"] += 1
        path = write_file(file_name(feed_date), raw if raw is not None else member_file(*lines))
        return run_and_publish(con, config, [path], f"R{counter['n']}")

    return _publish


def table(con, name: str) -> list[dict]:
    return rows(con, f"SELECT * FROM GOLD.{name} ORDER BY MEMBER_ID")


def test_fr7_sample_lands_one_member_per_country_table(publish, con, fixtures):
    publish(D1, raw=(fixtures / "members_20240115_09000000.txt").read_text())
    placed = {
        t: [(r["MEMBER_NAME"], r["COUNTRY_CODE"], r["AGE"], r["STALE_MEMBER"]) for r in table(con, t)] for t in TABLES
    }
    assert placed == {
        "TABLE_USA": [("Elena", "USA", 38, "Y")],
        "TABLE_INDIA": [("Ravi", "IND", 38, "Y")],
        "TABLE_PHILIPPINES": [("Mateo", "PHL", 38, "Y")],
        "TABLE_CANADA": [("Nora", "CAN", 38, "Y")],
        "TABLE_AUSTRALIA": [("Jacob", "AUS", 38, "Y")],
    }


def test_fr7_mover_leaves_the_old_table_and_records_where_it_came_from(publish, con):
    publish(D1, member_line(country="USA", last_flight="20240101"))
    publish(D2, member_line(country="IND", state="TN", last_flight="20240110"))
    assert table(con, "TABLE_USA") == []
    (india,) = table(con, "TABLE_INDIA")
    assert (india["MEMBER_ID"], india["PREVIOUS_COUNTRY_CODE"], india["VALID_FROM"]) == ("223457", "USA", D2)


def test_fr7_run_that_changes_nothing_writes_nothing(publish, con):
    publish(D1, member_line(), member_line(member_id="100002", country="IND"))
    before = table(con, "TABLE_INDIA")
    _, stats = publish(D2, member_line(tier="PLT"))  # only the USA member changes
    assert table(con, "TABLE_INDIA") == before
    india = next(s for s in stats if s.table_name == "GOLD.TABLE_INDIA")
    assert (india.inserted, india.updated, india.deleted) == (0, 0, 0)
    usa = next(s for s in stats if s.table_name == "GOLD.TABLE_USA")
    assert (usa.before, usa.inserted, usa.updated, usa.deleted, usa.after) == (1, 0, 1, 0, 1)


def test_dq39_every_table_records_a_balanced_flow(publish, con):
    publish(D1, member_line(country="USA", last_flight="20240101"))
    publish(D2, member_line(country="IND", last_flight="20240110"))
    stats = rows(
        con,
        "SELECT TABLE_NAME, ROWS_BEFORE, ROWS_INSERTED, ROWS_DELETED, ROWS_AFTER, FLOW_BALANCED "
        "FROM CTL.TABLE_STATS WHERE RUN_ID = 'R2' AND TABLE_NAME IN ('GOLD.TABLE_USA', 'GOLD.TABLE_INDIA') "
        "ORDER BY TABLE_NAME",
    )
    assert [tuple(s.values()) for s in stats] == [
        ("GOLD.TABLE_INDIA", 0, 1, 0, 1, True),
        ("GOLD.TABLE_USA", 1, 0, 1, 0, True),
    ]


def test_fr21_ageing_refresh_flips_stale_without_a_new_version(publish, con):
    publish(D1, member_line(last_flight="20240101"))
    assert table(con, "TABLE_USA")[0]["STALE_MEMBER"] == "N"
    publish(date(2024, 4, 15), member_line(member_id="100002", country="IND"))  # 105 days later, other member
    (usa,) = table(con, "TABLE_USA")
    assert (usa["STALE_MEMBER"], usa["LAST_RUN_ID"]) == ("Y", "R1")
    assert con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY WHERE MEMBER_ID = '223457'").fetchone() == (1,)


def test_fr7_gold_tables_equal_the_zero_storage_views(publish, con):
    publish(D1, member_line(country="USA", last_flight="20240101"), member_line(member_id="100002", country="AU"))
    publish(D2, member_line(country="IND", last_flight="20240110"))
    for name in TABLES:
        view = name.replace("TABLE_", "V_")
        diff = con.execute(
            f"SELECT MEMBER_ID, AGE, STALE_MEMBER, RECORD_HASH FROM GOLD.{name} "
            f"EXCEPT SELECT MEMBER_ID, AGE, STALE_MEMBER, RECORD_HASH FROM GOLD.{view}"
        ).fetchall()
        assert diff == [], name


def test_dq36_member_in_the_wrong_table_is_caught(publish, con, config):
    publish(D1, member_line(country="USA"))
    con.execute("INSERT INTO GOLD.TABLE_INDIA SELECT * FROM GOLD.TABLE_USA")
    failures = check_invariants(con, config)
    assert "DQ-6 one row per member across Gold" in failures
    assert "DQ-36 Gold equals the current members of each country" in failures


def test_dq38_stale_derived_value_is_caught(publish, con, config):
    publish(D1, member_line())
    con.execute("UPDATE GOLD.TABLE_USA SET AGE = AGE + 1")
    assert "DQ-38 Age and Stale are current as of CTL.AS_OF" in check_invariants(con, config)


def test_fr7_member_history_view_marks_country_moves(publish, con):
    publish(D1, member_line(country="USA", last_flight="20240101"))
    publish(D2, member_line(country="IND", last_flight="20240110"))
    moves = rows(
        con,
        "SELECT COUNTRY_CODE, PREVIOUS_COUNTRY_CODE, IS_COUNTRY_MOVE FROM GOLD.V_MEMBER_HISTORY ORDER BY VALID_FROM",
    )
    assert moves == [
        dict(COUNTRY_CODE="USA", PREVIOUS_COUNTRY_CODE=None, IS_COUNTRY_MOVE=False),
        dict(COUNTRY_CODE="IND", PREVIOUS_COUNTRY_CODE="USA", IS_COUNTRY_MOVE=True),
    ]
