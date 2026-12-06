"""The one-command walkthrough runs end to end and leaves the expected state behind."""

from skypoints.demo import run_demo
from tests.helpers import rows


def test_demo_end_to_end(tmp_path, capsys):
    con = run_demo(tmp_path / "demo.duckdb", work_dir=tmp_path / "work", keep_open=True)
    out = capsys.readouterr().out

    # Day 2: Elena moved USA → IND
    assert con.execute("SELECT count(*) FROM GOLD.TABLE_USA WHERE MEMBER_ID = '223457'").fetchone() == (0,)
    assert con.execute("SELECT PREVIOUS_COUNTRY_CODE FROM GOLD.TABLE_INDIA WHERE MEMBER_ID = '223457'").fetchone() == (
        "USA",
    )
    # Day 2 re-run is skipped
    assert "skipped (already loaded): members_20240116_09000000.txt" in out
    # Rejects: blank name (DQ-1), unknown country NZ (DQ-9), negative miles (DQ-21), malformed JSON (DQ-20),
    # Jonnathan's invalid enrollment date in AUS.xlsx (DQ-3)
    reasons = {r["REASON_CODE"] for r in rows(con, "SELECT REASON_CODE FROM SILVER.REJECTS")}
    assert reasons == {"DQ-1", "DQ-9", "DQ-21", "DQ-20", "DQ-3"}
    # Redemption status update, country at transaction time, orphan
    joined = {r["TXN_ID"]: r for r in rows(con, "SELECT * FROM GOLD.VW_MEMBER_REDEMPTIONS")}
    assert joined["RX10092"]["STATUS"] == "COMPLETED"
    assert (joined["RX10091"]["COUNTRY_AT_TXN"], joined["RX10093"]["COUNTRY_AT_TXN"]) == ("USA", "IND")
    assert joined["RX20001"]["IS_ORPHAN"] is True
    # Excel: Mike moved USA → AUS and is in Australia only, with no age (DOB "NULL")
    mike = rows(
        con,
        "SELECT g.COUNTRY_CODE, g.PREVIOUS_COUNTRY_CODE, g.AGE FROM GOLD.TABLE_AUSTRALIA g WHERE MEMBER_NAME = 'Mike'",
    )
    assert mike == [{"COUNTRY_CODE": "AUS", "PREVIOUS_COUNTRY_CODE": "USA", "AGE": None}]
    assert con.execute("SELECT count(*) FROM GOLD.TABLE_USA WHERE MEMBER_NAME = 'Mike'").fetchone() == (0,)
    assert "Country moves" in out
    con.close()
