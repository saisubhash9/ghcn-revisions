"""Command line entry point: `ghcn <command>`. Every pipeline step is a subcommand, so the scheduler
(launchd now, Airflow in phase 3) only ever calls this CLI."""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

import duckdb

from . import __version__, published
from .bucket import S3Bucket
from .capture import capture, clean_staging
from .partitions import BUCKET, ELEMENTS, FIRST_YEAR, parse_elements, parse_years, partitions
from .publish import PublishBlocked, publish
from .store import GOOD_OUTCOMES, AnotherRunActive, Store, default_data_dir, writer_lock

FAILED = ("rejected", "error")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ghcn", description=__doc__)
    parser.add_argument("--version", action="version", version=f"ghcn-revisions {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    def selection(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--years",
            default=f"{FIRST_YEAR}-{dt.date.today().year}",
            help="e.g. 2016-2026, 2024 or 2016,2020 (default: %(default)s)",
        )
        p.add_argument("--elements", default=",".join(ELEMENTS), help="default: %(default)s")

    def data_dir(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--data-dir", type=Path, default=None, help=f"default: $GHCN_DATA_DIR or {default_data_dir()}"
        )

    def capture_options(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--retries", type=int, default=3, help="attempts per partition when NOAA is mid-rewrite"
        )
        p.add_argument(
            "--retry-wait", type=float, default=60.0, help="seconds, multiplied by the attempt number"
        )
        p.add_argument(
            "--settle-minutes",
            type=float,
            default=10.0,
            help="a generation is still settling until its newest file is this old (default: %(default)s)",
        )

    def publish_options(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--allow-large-retractions",
            action="store_true",
            help="publish a partition even if it withdraws more than 1%% of its rows (check it first)",
        )

    plan = commands.add_parser("partitions", help="list the partitions a run would check")
    selection(plan)

    run = commands.add_parser("capture", help="check every partition and keep each new or changed generation")
    selection(run)
    data_dir(run)
    capture_options(run)

    pub = commands.add_parser("publish", help="diff, audit and publish a new version if anything changed")
    data_dir(pub)
    publish_options(pub)

    nightly = commands.add_parser("nightly", help="capture, then publish: what the scheduler runs")
    selection(nightly)
    data_dir(nightly)
    capture_options(nightly)
    publish_options(nightly)

    status = commands.add_parser("status", help="what the captures have recorded")
    data_dir(status)

    report = commands.add_parser(
        "report", help="how often NOAA really changed the data, from every capture so far"
    )
    data_dir(report)
    report.add_argument(
        "--out", type=Path, help="also write the report as JSON (e.g. results/revisions.json)"
    )

    serve = commands.add_parser("serve", help="the read API and chart page, on the live published version")
    data_dir(serve)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)

    changes = commands.add_parser("changes", help="what each published version changed (the revision report)")
    data_dir(changes)
    changes.add_argument("--version", dest="show_version", type=int, help="list this version's changed rows")
    changes.add_argument("--limit", type=int, default=20)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "partitions":
            return _partitions(args)
        if args.command in ("capture", "publish", "nightly"):
            return _write(args)
        if args.command == "status":
            return _status(args)
        if args.command == "serve":
            return _serve(args)
        if args.command == "report":
            return _report(args)
        return _changes(args)
    except ValueError as e:
        print(f"ghcn: {e}", file=sys.stderr)
        return 2
    except AnotherRunActive as e:
        print(f"ghcn: {e}", file=sys.stderr)
        return 3


def _partitions(args) -> int:
    selected = partitions(parse_years(args.years), parse_elements(args.elements))
    for p in selected:
        print(f"{p}\ts3://{BUCKET}/{p.prefix}")
    print(f"{len(selected)} partitions", file=sys.stderr)
    return 0


def _write(args) -> int:
    """capture, publish and nightly: the commands that change state, one writer at a time."""
    if args.command != "publish" and args.retries < 1:
        raise ValueError("--retries must be at least 1")
    root = args.data_dir or default_data_dir()
    exit_code = 0
    with writer_lock(root):
        store = Store(root)
        try:
            bucket = S3Bucket()
            if args.command in ("capture", "nightly"):
                exit_code = _run_capture(args, store, bucket)
            if args.command in ("publish", "nightly"):
                exit_code = max(exit_code, _run_publish(args, store, bucket, root))
        finally:
            store.close()
    return exit_code


def _run_capture(args, store: Store, bucket: S3Bucket) -> int:
    selected = partitions(parse_years(args.years), parse_elements(args.elements))
    removed = clean_staging(store.staging)
    if removed:
        print(f"removed {removed} unverified leftovers from an interrupted run", file=sys.stderr)
    # Microseconds: a rerun after a crash, or Airflow's one-partition runs, can start within the same second.
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    store.start_run(run_id, " ".join(sys.argv[1:]) or args.command)
    checks = capture(
        bucket,
        store,
        run_id,
        selected,
        retries=args.retries,
        retry_wait=args.retry_wait,
        settle=dt.timedelta(minutes=args.settle_minutes),
    )
    store.finish_run(run_id)
    for c in checks:
        f = c.fields
        rows = f"{f['rows']:>11,} rows" if f.get("rows") is not None else " " * 16
        uuid = (f.get("uuid") or "")[:8]
        print(f"{str(c.partition):<10} {c.outcome:<16} {uuid:<8} {rows}  {c.seconds:6.1f}s  {c.detail or ''}")
    counts = {o: sum(1 for c in checks if c.outcome == o) for o in dict.fromkeys(c.outcome for c in checks)}
    print(f"run {run_id}: " + ", ".join(f"{n} {o}" for o, n in counts.items()), file=sys.stderr)
    # Exit 1 (so the scheduler's log shows a failure) if NOAA broke the contract or something crashed, and
    # also if nothing at all was captured: a night of only torn reads is transient, but must not look fine.
    if any(c.outcome in FAILED for c in checks) or not any(c.outcome in GOOD_OUTCOMES for c in checks):
        return 1
    return 0


def _run_publish(args, store: Store, bucket: S3Bucket, root: Path) -> int:
    try:
        result = publish(bucket, store, root, allow_large_retractions=args.allow_large_retractions)
    except PublishBlocked as e:
        print(f"ghcn: {e}", file=sys.stderr)
        return 1
    for note in result.recovered:
        print(f"recovered {note}", file=sys.stderr)
    for p in result.partitions:
        c = p.counts
        what = (
            f"{p.rows:,} rows"
            if p.kind == "baseline"
            else f"{c.inserts} inserted, {c.value_updates} values and {c.flag_updates} flags corrected, "
            f"{c.retractions} retracted"
        )
        print(f"{str(p.partition):<10} {p.kind:<9} {what}  {p.detail or ''}")
    for w in result.warnings:
        print(f"warning: {w}", file=sys.stderr)
    if result.version is None:
        held = sum(1 for p in result.partitions if p.kind == "held")
        print("nothing new to publish" + (f" ({held} partitions held back)" if held else ""), file=sys.stderr)
        return 1 if held else 0
    print(
        f"published {published.name(result.version)}: {len(result.partitions)} partitions taken in"
        f"{', new station list' if result.stations_changed else ''}, marts built in {result.marts_seconds} s",
        file=sys.stderr,
    )
    return 1 if any(p.kind == "held" for p in result.partitions) else 0


def _report(args) -> int:
    import json

    from .report import revisions

    root = args.data_dir or default_data_dir()
    db = _open_state(root)
    if db is None:
        return 0
    try:
        r = revisions(db, published.current_version(root))
    finally:
        db.close()
    a = r["audit"]
    print(f"{r['nights']} nights of captures, {r['first_night']} to {r['last_night']}")
    print(
        f"NOAA republished a partition {r['republished']} times; {r['changed']} changed any row, "
        f"{r['renamed']} were renames that changed nothing"
    )
    print(f"audited across {r['published_versions']} published versions: {a['inserts']:,} inserted, "
          f"{a['value_corrections']:,} values corrected, {a['flag_only_changes']:,} flag-only changes, "
          f"{a['withdrawals']:,} withdrawn; {a['in_past_years']:,} of these in past years, at "
          f"{a['stations']:,} stations; {r['held_back']} partitions held back")  # fmt: skip
    print("night       checked  renamed  changed  failed")
    for n in r["per_night"]:
        print(f"{n['night']}  {n['checked']:>7}  {n['renamed']:>7}  {n['changed']:>7}  {n['failed']:>6}")
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(r, indent=2, default=str) + "\n")
        print(f"wrote {args.out}", file=sys.stderr)
    return 0


def _serve(args) -> int:
    import uvicorn

    from .api import create_app

    root = args.data_dir or default_data_dir()
    print(f"serving {root / 'published'} on http://{args.host}:{args.port}", file=sys.stderr)
    uvicorn.run(create_app(root), host=args.host, port=args.port, log_level="warning")
    return 0


def _open_state(root: Path):
    """Read-only, so it never blocks a capture. DuckDB allows one process at a time while it writes."""
    if not (root / "state.duckdb").exists():
        print(f"no captures yet in {root}")
        return None
    try:
        return duckdb.connect(str(root / "state.duckdb"), read_only=True)
    except (duckdb.IOException, duckdb.ConnectionException):  # another process, or this one, holds it
        print("a capture is running right now; try again when it finishes")
        return None


def _status(args) -> int:
    root = args.data_dir or default_data_dir()
    db = _open_state(root)
    if db is None:
        return 0
    try:
        runs = db.execute(
            """SELECT r.run_id, r.finished_at IS NOT NULL, count(c.*), string_agg(DISTINCT c.outcome, ',')
                 FROM runs r LEFT JOIN checks c USING (run_id)
                GROUP BY ALL ORDER BY r.run_id DESC LIMIT 10"""
        ).fetchall()
        print("recent runs:")
        for run_id, finished, checks, outcomes in runs:
            print(f"  {run_id}  {'done' if finished else 'INCOMPLETE'}  {checks} checks  {outcomes or ''}")
        totals = db.execute("SELECT outcome, count(*) FROM checks GROUP BY 1 ORDER BY 2 DESC").fetchall()
        print("all checks: " + ", ".join(f"{n} {o}" for o, n in totals))
        live = published.current_version(root)
        print(f"published: {published.name(live) if live else 'nothing yet'}")
        latest = db.execute(
            """SELECT year, element, outcome, uuid, rows, last_date FROM checks
               QUALIFY row_number() OVER (PARTITION BY year, element ORDER BY checked_at DESC) = 1
               ORDER BY year, element"""
        ).fetchall()
        print("latest check per partition:")
        for year, element, outcome, uuid, rows, last_date in latest:
            short = (uuid or "")[:8]
            print(f"  {year}/{element:<5} {outcome:<16} {short:<8} {rows or 0:>11,} rows  newest {last_date}")
    finally:
        db.close()
    return 0


def _changes(args) -> int:
    root = args.data_dir or default_data_dir()
    db = _open_state(root)
    if db is None:
        return 0
    try:
        if args.show_version is not None:
            rows = db.execute(
                """SELECT year, element, station_id, obs_date, kind, old_value, new_value,
                          old_q_flag, new_q_flag, old_m_flag, new_m_flag
                     FROM changes WHERE version = ? ORDER BY year, element, station_id, obs_date LIMIT ?""",
                [args.show_version, args.limit],
            ).fetchall()
            for r in rows:
                year, element, station, day, kind, ov, nv, oq, nq, om, nm = r
                print(
                    f"{year}/{element:<5} {station} {day} {kind:<8} value {ov}→{nv}  Q {oq}→{nq}  M {om}→{nm}"
                )
            return 0
        versions = db.execute(
            """SELECT v.version, v.published_at, count(p.*) FILTER (WHERE p.kind <> 'held'),
                      count(p.*) FILTER (WHERE p.kind = 'baseline'),
                      -- a held partition's diff was never published: leave it out of the totals
                      coalesce(sum(p.inserts) FILTER (WHERE p.kind <> 'held'), 0),
                      coalesce(sum(p.value_updates) FILTER (WHERE p.kind <> 'held'), 0),
                      coalesce(sum(p.flag_updates) FILTER (WHERE p.kind <> 'held'), 0),
                      coalesce(sum(p.retractions) FILTER (WHERE p.kind <> 'held'), 0),
                      count(p.*) FILTER (WHERE p.kind = 'held')
                 FROM versions v LEFT JOIN publishes p USING (version)
                WHERE v.status = 'published'
                GROUP BY ALL ORDER BY v.version DESC LIMIT ?""",
            [args.limit],
        ).fetchall()
        holds = db.execute(
            """SELECT p.version, p.year, p.element, p.retractions FROM publishes p
                WHERE p.kind = 'held' ORDER BY p.version DESC, p.year, p.element LIMIT ?""",
            [args.limit],
        ).fetchall()
        if not versions and not holds:
            print("no published versions yet")
            return 0
        print("version   published             partitions  inserted  values  flags  retracted  held")
        for v, at, parts, baselines, ins, vals, flags, retr, held in versions:
            label = f"{parts} ({baselines} new)" if baselines else str(parts)
            when = at.astimezone(dt.UTC)  # DuckDB returns aware timestamps in the machine's zone
            print(
                f"{published.name(v)}  {when:%Y-%m-%d %H:%M} UTC  {label:<10}  {ins:>8,}  {vals:>6,}  "
                f"{flags:>5,}  {retr:>9,}  {held}"
            )
        if holds:
            print("held back, needs review (publish with --allow-large-retractions once checked):")
            for v, year, element, retractions in holds:
                print(f"  {published.name(v)}  {year}/{element}  {retractions:,} retractions")
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
