from datetime import date

import pytest

from skypoints.ingest.bronze import load_member_file
from skypoints.ingest.flat_file import parse_member_file
from skypoints.transform.stage import stage_members
from tests.helpers import file_name, member_file, member_line

FEED = date(2024, 1, 15)


@pytest.fixture
def stage(con, config, write_file):
    """Load one member file into Bronze under run R1 and stage it; return STG_MEMBER rows as dicts."""

    def _stage(*lines: str, feed_date: date = FEED, run_id: str = "R1") -> list[dict]:
        path = write_file(file_name(feed_date), member_file(*lines))
        load_member_file(con, parse_member_file(path, config.member_layout), run_id)
        stage_members(con, run_id, config)
        cur = con.execute("SELECT * FROM SILVER.STG_MEMBER ORDER BY SOURCE_LINE_NO")
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]

    return _stage


def test_fr1_bronze_keeps_header_and_detail_rows_with_lineage(con, config, fixtures):
    parsed = parse_member_file(fixtures / "members_20240115_09000000.txt", config.member_layout)
    load_member_file(con, parsed, "R1")
    rows = con.execute(
        "SELECT RECORD_TYPE, COUNT(*), MIN(SOURCE_LINE_NO), MAX(FEED_DATE) FROM BRONZE.MEMBER_PROFILE_RAW "
        "GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert rows == [("D", 5, 2, FEED), ("H", 1, 1, FEED)]


def test_fr5_staging_has_every_sample_row_with_age_and_stale(con, config, fixtures):
    parsed = parse_member_file(fixtures / "members_20240115_09000000.txt", config.member_layout)
    load_member_file(con, parsed, "R1")
    assert stage_members(con, "R1", config) == 5
    rows = con.execute("SELECT MEMBER_ID, AGE, STALE_MEMBER, STAGED_BY_RUN_ID FROM SILVER.STG_MEMBER").fetchall()
    assert len(rows) == 5
    assert all(age == 38 and stale == "Y" and run == "R1" for _, age, stale, run in rows)


def test_fr3_country_aliases_map_to_iso_codes(stage):
    rows = stage(member_line(country="PHIL"), member_line(member_id="2", country=" au "), member_line(country="XX"))
    assert [r["COUNTRY_CODE"] for r in rows] == ["PHL", "AUS", None]
    assert [r["COUNTRY_RAW"] for r in rows] == ["PHIL", "AU", "XX"]


def test_fr3_dates_use_the_format_of_their_column(stage):
    (row,) = stage(member_line(enrolled="20101012", last_flight="20121013", dob="03051985"))
    assert row["ENROLLMENT_DATE"] == date(2010, 10, 12)
    assert row["LAST_FLIGHT_DATE"] == date(2012, 10, 13)
    assert row["DOB"] == date(1985, 3, 5)


def test_fr3_seven_digit_dob_padded_and_flagged(stage):
    (row,) = stage(member_line(dob="3051985"))
    assert row["DOB"] == date(1985, 3, 5)
    assert row["DOB_REPAIRED"] is True


def test_fr3_invalid_dates_become_null(stage):
    (row,) = stage(member_line(enrolled="20211313", last_flight="2022-01-05", dob="13401985"))
    assert (row["ENROLLMENT_DATE"], row["LAST_FLIGHT_DATE"], row["DOB"]) == (None, None, None)


def test_fr3_trims_padded_values_and_treats_blank_and_null_text_as_null(stage):
    (row,) = stage(member_line(name="  Elena ", tier=" gld  ", agent="   ", dob="NULL", state="null"))
    assert row["MEMBER_NAME"] == "Elena"
    assert row["TIER_CODE"] == "GLD"
    assert row["AGENT_NAME"] is None
    assert row["DOB"] is None
    assert row["STATE"] is None


def test_fr3_member_id_stays_a_string(stage):
    (row,) = stage(member_line(member_id="007"))
    assert row["MEMBER_ID"] == "007"


@pytest.mark.parametrize(
    ("feed_date", "expected_age"),
    [(date(2024, 3, 4), 38), (date(2024, 3, 5), 39), (date(2024, 12, 31), 39)],
)
def test_fr4_age_in_completed_years_as_of_feed_date(stage, feed_date, expected_age):
    (row,) = stage(member_line(dob="03051985"), feed_date=feed_date)
    assert row["AGE"] == expected_age


def test_fr4_age_null_when_dob_missing(stage):
    (row,) = stage(member_line(dob=""))
    assert row["AGE"] is None


@pytest.mark.parametrize(("last_flight", "days", "stale"), [("20231017", 90, "N"), ("20231016", 91, "Y")])
def test_fr5_stale_after_90_days(stage, last_flight, days, stale):
    (row,) = stage(member_line(last_flight=last_flight))
    assert row["DAYS_SINCE_LAST_FLIGHT"] == days
    assert row["STALE_MEMBER"] == stale


def test_fr5_never_flown_counts_as_stale(stage):
    (row,) = stage(member_line(last_flight=""))
    assert row["STALE_MEMBER"] == "Y"


def test_fr3_staging_is_refilled_by_every_run(stage):
    stage(member_line(), member_line(member_id="2"), run_id="R1")
    rows = stage(member_line(member_id="3"), run_id="R2")
    assert [(r["MEMBER_ID"], r["STAGED_BY_RUN_ID"]) for r in rows] == [("3", "R2")]


def test_fr6_record_hash_ignores_derived_columns(stage):
    (day1,) = stage(member_line(), feed_date=date(2024, 1, 15), run_id="R1")
    (day2,) = stage(member_line(), feed_date=date(2024, 6, 15), run_id="R2")
    assert day1["AGE"] != day2["AGE"]
    assert day1["RECORD_HASH"] == day2["RECORD_HASH"]
