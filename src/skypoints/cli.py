"""Command line entry point: `skypoints <command>`."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from skypoints import __version__


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="skypoints", description="SkyPoints member data pipeline")
    parser.add_argument("--version", action="store_true", help="print the version and exit")
    parser.add_subparsers(dest="command")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.version:
        print(__version__)
        return 0
    if args.command is None:
        parser.print_help()
        return 2
    return 0  # pragma: no cover - commands are added by later milestones


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
