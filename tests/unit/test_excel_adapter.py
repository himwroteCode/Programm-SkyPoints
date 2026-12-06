from pathlib import Path

import pytest

from skypoints.ingest.excel_adapter import convert_workbook, excel_member_id

EXCEL = Path(__file__).resolve().parents[2] / "data" / "sample" / "excel"


def records(name: str) -> dict[str, dict]:
    return {r["MEMBER_NAME"]: r for r in convert_workbook(EXCEL / name)}


def test_a12_country_comes_from_the_file_name():
    assert {r["COUNTRY"] for r in convert_workbook(EXCEL / "IND.xlsx")} == {"IND"}


def test_a12_member_id_is_derived_from_the_name_so_mike_is_one_member():
    assert (
        records("AUS.xlsx")["Mike"]["MEMBER_ID"] == records("USA.xlsx")["Mike"]["MEMBER_ID"] == excel_member_id("Mike")
    )
    assert excel_member_id("Mike") != excel_member_id("Sam")
    assert len(excel_member_id("Mike")) == 6 and excel_member_id("Mike").isdigit()


def test_a12_excel_dates_become_spec_formats():
    vikas = records("IND.xlsx")["Vikas"]
    assert (vikas["ENROLLMENT_DATE"], vikas["LAST_FLIGHT_DATE"], vikas["DOB"]) == ("20220101", "20220615", "12011998")


def test_a12_integer_dates_with_a_lost_leading_zero_are_padded():
    john = records("USA.xlsx")["John"]
    assert (john["ENROLLMENT_DATE"], john["LAST_FLIGHT_DATE"]) == ("20220105", "20220115")


def test_a12_bad_values_pass_through_for_the_dq_gate_to_judge():
    aus = records("AUS.xlsx")
    assert aus["Mike"]["DOB"] == "NULL"
    assert aus["Jonnathan"]["ENROLLMENT_DATE"] == "2021-13-13"


def test_a12_columns_outside_the_specification_are_dropped():
    assert all("INDIVIDUAL_OR_CORPORATE" not in r for r in convert_workbook(EXCEL / "IND.xlsx"))


def test_a12_unknown_layout_is_refused(tmp_path):
    from openpyxl import Workbook

    wb = Workbook()
    wb.active.append(["Something", "Else"])
    wb.active.append([1, 2])
    path = tmp_path / "USA.xlsx"
    wb.save(path)
    with pytest.raises(ValueError, match="Member Name"):
        convert_workbook(path)
