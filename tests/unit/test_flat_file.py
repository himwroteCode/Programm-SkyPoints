from datetime import date

import pytest

from skypoints.config import load_config
from skypoints.ingest.flat_file import FileRejected, parse_file_name, parse_member_file

HEADER = "|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active"
ELENA = "|D|Elena|223457|20101012|20121013|GLD|Sam|CA|USA|03051985|A"


@pytest.fixture
def layout():
    return load_config().member_layout


def test_fr1_file_name_gives_feed_date_and_timestamp():
    assert parse_file_name(
        "members_20240115_09000000.txt", r"^members_(?P<feed_date>\d{8})_(?P<file_ts>\d{8})\.txt$"
    ) == (
        date(2024, 1, 15),
        "09000000",
    )


def test_fr1_sample_file_keeps_header_and_five_detail_rows_with_line_numbers(fixtures, layout):
    parsed = parse_member_file(fixtures / "members_20240115_09000000.txt", layout)

    assert parsed.feed_date == date(2024, 1, 15)
    assert [r.record_type for r in parsed.rows] == ["H", "D", "D", "D", "D", "D"]
    assert [r.line_no for r in parsed.rows] == [1, 2, 3, 4, 5, 6]
    elena = parsed.rows[1]
    assert elena.values["MEMBER_NAME"] == "Elena"
    assert elena.values["MEMBER_ID"] == "223457"
    assert elena.values["COUNTRY"] == "USA"
    assert elena.values["DOB"] == "03051985"
    assert elena.raw_line == ELENA


def test_fr1_values_are_kept_as_strings_with_leading_zeros(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n|D|Ann|007|20101012||GLD||CA|USA|3051985|A\n")
    row = parse_member_file(path, layout).rows[1]
    assert row.values["MEMBER_ID"] == "007"
    assert row.values["DOB"] == "3051985"
    assert row.values["LAST_FLIGHT_DATE"] == ""


def test_dq13_columns_are_mapped_by_header_name_not_position(write_file, layout):
    header = "|H|Member_Id|Member_Name|Country|Enrollment_Date"
    path = write_file("members_20240115_09000000.txt", f"{header}\n|D|223457|Elena|USA|20101012\n")
    row = parse_member_file(path, layout).rows[1]
    assert row.values["MEMBER_ID"] == "223457"
    assert row.values["MEMBER_NAME"] == "Elena"
    assert row.values["COUNTRY"] == "USA"
    assert row.values["DOB"] is None  # column not in this file


def test_dq13_header_without_post_code_parses_and_warns(fixtures, layout):
    parsed = parse_member_file(fixtures / "members_20240115_09000000.txt", layout)
    assert any(w.startswith("DQ-13") and "POST_CODE" in w for w in parsed.warnings)


def test_dq13_unknown_header_name_reported(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}|Loyalty_Score\n{ELENA}|7\n")
    parsed = parse_member_file(path, layout)
    assert any("Loyalty_Score" in w for w in parsed.warnings)


def test_dq13_missing_mandatory_column_fails_the_file(write_file, layout):
    path = write_file("members_20240115_09000000.txt", "|H|Member_Name|Country\n|D|Elena|USA\n")
    with pytest.raises(FileRejected) as err:
        parse_member_file(path, layout)
    assert err.value.rule_id == "DQ-13"
    assert "MEMBER_ID" in str(err.value)


def test_dq12_header_must_be_the_first_line(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{ELENA}\n{HEADER}\n")
    with pytest.raises(FileRejected) as err:
        parse_member_file(path, layout)
    assert err.value.rule_id == "DQ-12"


def test_dq12_second_header_fails_the_file(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n{ELENA}\n{HEADER}\n")
    with pytest.raises(FileRejected) as err:
        parse_member_file(path, layout)
    assert err.value.rule_id == "DQ-12"


def test_dq12_trailer_count_must_match_detail_rows(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n{ELENA}\n|T|2\n")
    with pytest.raises(FileRejected) as err:
        parse_member_file(path, layout)
    assert err.value.rule_id == "DQ-12"


def test_dq12_matching_trailer_sets_expected_rows(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n{ELENA}\n|T|1\n")
    assert parse_member_file(path, layout).expected_rows == 1


def test_dq11_unknown_record_type_is_kept_for_the_gate(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n|X|garbage\n{ELENA}\n")
    rows = parse_member_file(path, layout).rows
    assert [r.record_type for r in rows] == ["H", "X", "D"]


def test_dq14_field_count_is_recorded_per_line(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n|D|Elena|223457|20101012\n")
    rows = parse_member_file(path, layout).rows
    assert rows[0].field_count == 10  # data fields after the record type
    assert rows[1].field_count == 3


def test_fr1_blank_lines_are_ignored_and_line_numbers_stay_physical(write_file, layout):
    path = write_file("members_20240115_09000000.txt", f"{HEADER}\n\n{ELENA}\n")
    rows = parse_member_file(path, layout).rows
    assert [r.line_no for r in rows] == [1, 3]


def test_fr1_feed_date_can_be_given_when_the_name_has_none(write_file, layout):
    path = write_file("anything.txt", f"{HEADER}\n{ELENA}\n")
    assert parse_member_file(path, layout, feed_date=date(2024, 2, 1)).feed_date == date(2024, 2, 1)


def test_fr1_unrecognised_file_name_without_feed_date_fails(write_file, layout):
    path = write_file("anything.txt", f"{HEADER}\n{ELENA}\n")
    with pytest.raises(FileRejected):
        parse_member_file(path, layout)
