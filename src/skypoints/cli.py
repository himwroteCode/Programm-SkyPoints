"""Command line entry point: `skypoints <command>` (FR-11)."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path

from skypoints import __version__

DEFAULT_DB = "skypoints.duckdb"


def _feed_date(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="skypoints", description="SkyPoints member data pipeline")
    parser.add_argument("--version", action="store_true", help="print the version and exit")
    commands = parser.add_subparsers(dest="command")

    run = commands.add_parser("run", help="run the pipeline over member and/or redemption files")
    run.add_argument("--db", default=DEFAULT_DB, help="DuckDB file (default: %(default)s)")
    run.add_argument("--members", nargs="*", type=Path, default=[], help="member profile files (pipe-delimited)")
    run.add_argument("--redemptions", nargs="*", type=Path, default=[], help="redemption files (JSON / NDJSON)")
    run.add_argument("--feed-date", type=_feed_date, help="YYYYMMDD, when the file names carry none")

    report = commands.add_parser("report", help="print runs, country tables, rejects and warnings")
    report.add_argument("--db", default=DEFAULT_DB)

    reset = commands.add_parser("reset", help="delete the local DuckDB file")
    reset.add_argument("--db", default=DEFAULT_DB)

    demo = commands.add_parser("demo", help="walk through the sample feeds day by day on a fresh database")
    demo.add_argument("--db", default=DEFAULT_DB)

    sql = commands.add_parser("sql", help="Snowflake reference SQL")
    sql.add_argument("action", choices=["render"], help="render sql/snowflake/ from its templates and config/")

    excel = commands.add_parser("convert-excel", help="convert an Excel sample to the member file layout")
    excel.add_argument("workbook", type=Path)
    excel.add_argument("--out", type=Path, required=True, help="member file to write")
    return parser


def _open(db: str):
    from skypoints.config import load_config
    from skypoints.db import bootstrap, connect

    config = load_config()
    con = connect(db)
    bootstrap(con, config)
    return con, config


def cmd_run(args: argparse.Namespace) -> int:
    from skypoints import pipeline
    from skypoints.report import format_run

    con, config = _open(args.db)
    try:
        result = pipeline.run(con, config, args.members, args.redemptions, args.feed_date)
    finally:
        con.close()
    print(format_run(result))
    return 0 if result.status == "SUCCEEDED" else 1


def cmd_report(args: argparse.Namespace) -> int:
    from skypoints.report import database_report

    con, _ = _open(args.db)
    try:
        print(database_report(con))
    finally:
        con.close()
    return 0


def cmd_reset(args: argparse.Namespace) -> int:
    for path in (Path(args.db), Path(f"{args.db}.wal")):
        path.unlink(missing_ok=True)
    print(f"removed {args.db}")
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    from skypoints.demo import run_demo

    run_demo(Path(args.db))
    return 0


def cmd_convert_excel(args: argparse.Namespace) -> int:
    from skypoints.ingest.excel_adapter import convert_workbook, write_member_file

    records = convert_workbook(args.workbook)
    write_member_file(records, args.out)
    print(f"wrote {len(records)} members to {args.out}")
    return 0


def cmd_sql(args: argparse.Namespace) -> int:
    from skypoints.config import load_config
    from skypoints.snowflake import write_all

    changed = write_all(load_config())
    print("rendered sql/snowflake/: " + (", ".join(changed) if changed else "no changes"))
    return 0


COMMANDS = {
    "sql": cmd_sql,
    "run": cmd_run,
    "report": cmd_report,
    "reset": cmd_reset,
    "demo": cmd_demo,
    "convert-excel": cmd_convert_excel,
}


def main(argv: Sequence[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # the summary uses ✅ ⚠ ❌, also on a Windows console
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.version:
        print(__version__)
        return 0
    if args.command is None:
        parser.print_help()
        return 2
    return COMMANDS[args.command](args)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
