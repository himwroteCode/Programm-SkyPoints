"""FR-11: the CLI runs the pipeline on a local DuckDB file and reports on it."""

from skypoints.cli import main


def test_fr11_run_then_report(tmp_path, fixtures, capsys):
    db = tmp_path / "sp.duckdb"
    code = main([
        "run", "--db", str(db),
        "--members", str(fixtures / "members_20240115_09000000.txt"),
        "--redemptions", str(fixtures / "redemptions_20240115_09000000.json"),
    ])  # fmt: skip
    out = capsys.readouterr().out
    assert code == 0
    assert "RUN-0001" in out and "SUCCEEDED" in out

    assert main(["report", "--db", str(db)]) == 0
    report = capsys.readouterr().out
    for table in ("TABLE_USA", "TABLE_INDIA", "TABLE_PHILIPPINES", "TABLE_CANADA", "TABLE_AUSTRALIA"):
        assert table in report
    assert "DQ-5" in report


def test_fr11_failed_run_exits_non_zero(tmp_path, write_file, capsys):
    bad = write_file("members_20240115_09000000.txt", "|H|Member_Name\n|D|Elena\n")
    assert main(["run", "--db", str(tmp_path / "sp.duckdb"), "--members", str(bad)]) == 1
    assert "DQ-13" in capsys.readouterr().out


def test_fr11_reset_deletes_the_database(tmp_path, fixtures):
    db = tmp_path / "sp.duckdb"
    main(["run", "--db", str(db), "--members", str(fixtures / "members_20240115_09000000.txt")])
    assert db.exists()
    assert main(["reset", "--db", str(db)]) == 0
    assert not db.exists()


def test_a12_convert_excel_writes_a_member_file(tmp_path, capsys):
    from pathlib import Path

    workbook = Path(__file__).resolve().parents[2] / "data" / "sample" / "excel" / "USA.xlsx"
    out = tmp_path / "usa.txt"
    assert main(["convert-excel", str(workbook), "--out", str(out)]) == 0
    lines = out.read_text().splitlines()
    assert lines[0].startswith("|H|Member_Name|Member_Id")
    assert len(lines) == 4
    assert "wrote 3 members" in capsys.readouterr().out
