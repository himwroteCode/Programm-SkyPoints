"""FR-6 / FR-20: latest record wins into SILVER.MEMBER_HISTORY (SCD2) and V_MEMBER_CURRENT."""

from datetime import date

import pytest

from skypoints.dq.invariants import check_invariants
from tests.helpers import file_name, member_file, member_line, rows, run_members

D1, D2, D3 = date(2024, 1, 15), date(2024, 1, 16), date(2024, 1, 17)


@pytest.fixture
def day(con, config, write_file):
    """Run one or more daily files through the member flow: day((feed_date, [lines]), ..., run_id=...)."""
    counter = {"n": 0}

    def _day(*days: tuple[date, list[str]], run_id: str | None = None):
        counter["n"] += 1
        run = run_id or f"R{counter['n']}"
        paths = [write_file(file_name(d), member_file(*lines)) for d, lines in days]
        result = run_members(con, config, paths, run)
        assert check_invariants(con, config, layers=("SILVER",)) == {}
        return result

    return _day


def history(con, member_id="223457"):
    return rows(
        con,
        "SELECT COUNTRY_CODE, TIER_CODE, VALID_FROM, VALID_TO, IS_CURRENT, LAST_RUN_ID, CLOSED_BY_RUN_ID "
        "FROM SILVER.MEMBER_HISTORY WHERE MEMBER_ID = $m ORDER BY VALID_FROM",
        {"m": member_id},
    )


def current(con, member_id="223457"):
    return rows(con, "SELECT * FROM SILVER.V_MEMBER_CURRENT WHERE MEMBER_ID = $m", {"m": member_id})


def test_fr6_sample_creates_one_current_version_per_member(day, con, fixtures):
    result = day((D1, (fixtures / "members_20240115_09000000.txt").read_text().splitlines()[1:]))
    assert (result.inserted, result.closed) == (5, 0)
    assert con.execute("SELECT count(*) FROM SILVER.V_MEMBER_CURRENT").fetchone() == (5,)
    assert rows(con, "SELECT DISTINCT VALID_FROM, VALID_TO, IS_CURRENT FROM SILVER.MEMBER_HISTORY") == [
        {"VALID_FROM": D1, "VALID_TO": None, "IS_CURRENT": True}
    ]


def test_fr6_member_moving_country_closes_old_version_and_opens_new_one(day, con):
    day((D1, [member_line(country="USA", last_flight="20240101")]))
    result = day((D2, [member_line(country="IND", state="TN", last_flight="20240110")]))

    assert (result.inserted, result.closed) == (1, 1)
    assert history(con) == [
        dict(COUNTRY_CODE="USA", TIER_CODE="GLD", VALID_FROM=D1, VALID_TO=D2, IS_CURRENT=False,
             LAST_RUN_ID="R1", CLOSED_BY_RUN_ID="R2"),
        dict(COUNTRY_CODE="IND", TIER_CODE="GLD", VALID_FROM=D2, VALID_TO=None, IS_CURRENT=True,
             LAST_RUN_ID="R2", CLOSED_BY_RUN_ID=None),
    ]  # fmt: skip
    (cur,) = current(con)
    assert (cur["COUNTRY_CODE"], cur["PREVIOUS_COUNTRY_CODE"]) == ("IND", "USA")


def test_fr6_older_record_on_a_later_day_adds_no_version(day, con):
    day((D1, [member_line(country="USA", last_flight="20240101")]))
    day((D2, [member_line(country="IND", last_flight="20240110")]))
    result = day((D3, [member_line(country="CAN", last_flight="20231231")]))
    assert result.inserted == 0
    assert [h["COUNTRY_CODE"] for h in history(con)] == ["USA", "IND"]


def test_fr6_same_record_again_adds_no_version(day, con):
    day((D1, [member_line()]))
    assert day((D1, [member_line()])).inserted == 0  # same file re-run
    assert day((D2, [member_line()])).inserted == 0  # unchanged record on the next day
    assert len(history(con)) == 1


def test_fr6_attribute_change_with_same_flight_date_adds_a_version(day, con):
    day((D1, [member_line(tier="GLD")]))
    day((D2, [member_line(tier="PLT")]))
    assert [h["TIER_CODE"] for h in history(con)] == ["GLD", "PLT"]


def test_fr6_latest_flight_wins_inside_one_file_whatever_the_order(day, con):
    day((D1, [member_line(country="IND", last_flight="20240110"), member_line(country="USA", last_flight="20240101")]))
    assert [h["COUNTRY_CODE"] for h in history(con)] == ["IND"]


def test_fr6_three_days_in_one_run_give_chained_versions(day, con):
    day(
        (D1, [member_line(country="USA", last_flight="20240101")]),
        (D2, [member_line(country="IND", last_flight="20240102")]),
        (D3, [member_line(country="CAN", last_flight="20240103")]),
    )
    assert [(h["COUNTRY_CODE"], h["VALID_FROM"], h["VALID_TO"], h["IS_CURRENT"]) for h in history(con)] == [
        ("USA", D1, D2, False),
        ("IND", D2, D3, False),
        ("CAN", D3, None, True),
    ]


def test_fr6_range_gives_the_same_history_as_day_by_day(con, config, write_file):
    days = [
        (D1, [member_line(country="USA", last_flight="20240101"), member_line(member_id="100002")]),
        (D2, [member_line(country="IND", last_flight="20240102")]),
        (D3, [member_line(country="IND", last_flight="20240101"), member_line(member_id="100002", tier="SLV")]),
    ]
    paths = [write_file(file_name(d), member_file(*lines)) for d, lines in days]
    for i, path in enumerate(paths):
        run_members(con, config, [path], f"D{i}")
    one_by_one = rows(con, "SELECT * EXCLUDE (LAST_RUN_ID, CLOSED_BY_RUN_ID, UPDATED_AT) FROM SILVER.MEMBER_HISTORY "
                           "ORDER BY MEMBER_ID, VALID_FROM")  # fmt: skip
    con.execute("DELETE FROM SILVER.MEMBER_HISTORY")
    run_members(con, config, paths, "RANGE")
    in_one_run = rows(con, "SELECT * EXCLUDE (LAST_RUN_ID, CLOSED_BY_RUN_ID, UPDATED_AT) FROM SILVER.MEMBER_HISTORY "
                           "ORDER BY MEMBER_ID, VALID_FROM")  # fmt: skip
    assert in_one_run == one_by_one


def test_fr6_rejected_rows_never_reach_silver(day, con):
    day((D1, [member_line(), member_line(member_id="555555", country="XX")]))
    assert con.execute("SELECT count(*) FROM SILVER.MEMBER_HISTORY WHERE MEMBER_ID = '555555'").fetchone() == (0,)


def test_fr16_rows_of_a_disabled_country_are_held_not_rejected(day, con):
    con.execute("UPDATE CTL.COUNTRY_CONTROL SET IS_ENABLED = FALSE WHERE COUNTRY_CODE = 'PHL'")
    day((D1, [member_line(country="PHIL")]))
    assert history(con) == []
    assert con.execute("SELECT count(*) FROM SILVER.REJECTS").fetchone() == (0,)


def test_fr21_current_view_recomputes_age_and_stale_as_of_the_latest_feed(day, con):
    day((D1, [member_line(dob="03051985", last_flight="20240101")]))
    day((date(2024, 6, 15), [member_line(member_id="100002")]))
    (cur,) = current(con)
    assert (cur["AS_OF_DATE"], cur["AGE"], cur["STALE_MEMBER"]) == (date(2024, 6, 15), 39, "Y")
    stored = rows(con, "SELECT AGE, STALE_MEMBER FROM SILVER.MEMBER_HISTORY WHERE MEMBER_ID = '223457'")
    assert stored == [{"AGE": 38, "STALE_MEMBER": "N"}]  # point in time, as of the version's feed date


def test_fr21_as_of_date_never_moves_backwards(day, con):
    day((D2, [member_line()]))
    day((D1, [member_line(member_id="100002")]))
    assert con.execute("SELECT AS_OF_DATE FROM CTL.AS_OF").fetchone() == (D2,)


def test_dq6_invariant_catches_two_current_versions(day, con, config):
    day((D1, [member_line()]))
    con.execute("INSERT INTO SILVER.MEMBER_HISTORY SELECT * FROM SILVER.MEMBER_HISTORY")
    assert "DQ-6 one current version per member" in check_invariants(con, config, layers=("SILVER",))


def test_dq6_invariant_catches_a_gap_between_versions(day, con, config):
    day((D1, [member_line(country="USA", last_flight="20240101")]))
    day((D2, [member_line(country="IND", last_flight="20240110")]))
    con.execute("UPDATE SILVER.MEMBER_HISTORY SET VALID_TO = DATE '2024-01-20' WHERE NOT IS_CURRENT")
    assert "DQ-6 versions are contiguous" in check_invariants(con, config, layers=("SILVER",))
