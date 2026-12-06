import json
from datetime import date

import pytest

from skypoints.ingest.flat_file import FileRejected
from skypoints.ingest.json_feed import parse_redemption_file


def test_fr2_single_object_file_is_one_member_object(fixtures):
    parsed = parse_redemption_file(fixtures / "redemptions_20240115_09000000.json")
    assert parsed.feed_date == date(2024, 1, 15)
    (row,) = parsed.rows
    assert row.line_no == 1
    assert json.loads(row.payload)["member_id"] == "223457"


def test_fr2_ndjson_keeps_malformed_lines_for_the_gate(write_file):
    text = '{"member_id": "1", "redemptions": []}\n{not json\n\n{"member_id": "2", "redemptions": []}\n'
    parsed = parse_redemption_file(write_file("redemptions_20240115_09000000.ndjson", text))
    assert [(r.line_no, r.payload is None) for r in parsed.rows] == [(1, False), (2, True), (4, False)]
    assert parsed.rows[1].raw_text == "{not json"


def test_fr2_json_array_gives_one_row_per_member_object(write_file):
    text = json.dumps([{"member_id": "1"}, {"member_id": "2"}, {"member_id": "3"}])
    parsed = parse_redemption_file(write_file("redemptions_20240115_09000000.json", text))
    assert [r.line_no for r in parsed.rows] == [1, 2, 3]


def test_fr2_a_value_that_is_not_an_object_is_malformed(write_file):
    parsed = parse_redemption_file(write_file("redemptions_20240115_09000000.ndjson", '"just a string"\n'))
    assert parsed.rows[0].payload is None


def test_fr2_unparsable_array_fails_the_file(write_file):
    with pytest.raises(FileRejected) as err:
        parse_redemption_file(write_file("redemptions_20240115_09000000.json", '[{"member_id": "1"},'))
    assert err.value.rule_id == "DQ-20"
