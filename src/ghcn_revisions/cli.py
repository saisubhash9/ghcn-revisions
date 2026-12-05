"""Command line entry point: `ghcn <command>`. Every pipeline step will be a subcommand here,
so the scheduler (launchd, then Airflow) only ever calls this CLI."""

from __future__ import annotations

import argparse
import datetime as dt
import sys

from . import __version__
from .partitions import BUCKET, ELEMENTS, FIRST_YEAR, parse_elements, parse_years, partitions


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ghcn", description=__doc__)
    parser.add_argument("--version", action="version", version=f"ghcn-revisions {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    plan = commands.add_parser("partitions", help="list the partitions a run would check")
    plan.add_argument(
        "--years",
        default=f"{FIRST_YEAR}-{dt.date.today().year}",
        help="e.g. 2016-2026, 2024 or 2016,2020 (default: %(default)s)",
    )
    plan.add_argument("--elements", default=",".join(ELEMENTS), help="default: %(default)s")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "partitions":
        try:
            selected = partitions(parse_years(args.years), parse_elements(args.elements))
        except ValueError as e:
            print(f"ghcn: {e}", file=sys.stderr)
            return 2
        for p in selected:
            print(f"{p}\ts3://{BUCKET}/{p.prefix}")
        print(f"{len(selected)} partitions", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
