"""The backfill benchmark, on real NOAA data: results/backfill-<date>-<machine>.json.

  1. clean:   `ghcn capture` + `ghcn publish` into an empty data directory (every partition, 2016 to now)
  2. resumed: the same into a second empty directory, but SIGKILLed after --kill-after partitions, then rerun.
              The rerun must download only the partitions the killed run had not finished, and publish the
              same fingerprints as the clean run for every generation both saw.
  3. idle:    one more nightly on the clean directory, when NOAA has usually changed nothing since.

Each step is a separate process, measured for wall time and peak memory (the largest single process,
including the dbt child). About 1.6 GB is downloaded in total. The data directories are deleted afterwards.

  uv run python bench/backfill.py [--kill-after 16] [--work ~/ghcn-bench]
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from importlib.metadata import version
from pathlib import Path

import duckdb

from ghcn_revisions import published

ROOT = Path(__file__).resolve().parent.parent
MARKER = ".ghcn-bench"

# Runs a command and reports its peak memory: ru_maxrss of RUSAGE_CHILDREN is the largest waited-for
# descendant (the CLI or its dbt child), in bytes on macOS and kilobytes on Linux.
MEASURE = """
import json, resource, subprocess, sys
code = subprocess.call(sys.argv[1:])
peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
print(json.dumps({"code": code, "peak_bytes": peak}), file=sys.stderr)
"""


def ghcn(data: Path, *args: str, kill_at: str | None = None) -> dict:
    env = {**os.environ, "GHCN_DATA_DIR": str(data)}
    env.pop("GHCN_KILL_AT", None)
    if kill_at:
        env["GHCN_KILL_AT"] = kill_at
    started = time.monotonic()
    done = subprocess.run(
        [sys.executable, "-c", MEASURE, sys.executable, "-m", "ghcn_revisions.cli", *args],
        env=env,
        capture_output=True,
        text=True,
    )
    seconds = round(time.monotonic() - started, 1)
    measured = json.loads(done.stderr.strip().splitlines()[-1])
    print(f"  ghcn {' '.join(args)}: exit {measured['code']}, {seconds} s", file=sys.stderr)
    return {
        "command": "ghcn " + " ".join(args),
        "exit": measured["code"],
        "seconds": seconds,
        "peak_gb": round(measured["peak_bytes"] / 1e9, 2),
        "output": done.stdout.strip().splitlines()[-3:],
    }


def outcomes(data: Path, run_index: int) -> dict:
    """Outcome counts of the n-th capture run in this data directory (0 = first)."""
    with duckdb.connect(str(data / "state.duckdb"), read_only=True) as db:
        run_id = db.execute(
            "SELECT run_id FROM runs ORDER BY run_id LIMIT 1 OFFSET ?", [run_index]
        ).fetchone()[0]
        return dict(
            db.execute(
                "SELECT outcome, count(*) FROM checks WHERE run_id = ? GROUP BY 1", [run_id]
            ).fetchall()
        )


def captured(data: Path) -> dict:
    """What the live version serves (read from CURRENT and its manifest, not from our own bookkeeping): per
    partition, NOAA's generation and our fingerprint of it, plus the bytes downloaded for it."""
    live = published.current(data)
    if live is None:
        raise SystemExit(f"nothing was published in {data}")
    with duckdb.connect(str(data / "state.duckdb"), read_only=True) as db:
        sizes = dict(
            db.execute(
                """SELECT uuid || fingerprint, bytes FROM checks WHERE outcome IN ('baseline', 'changed')"""
            ).fetchall()
        )
    return {
        "version": live.version,
        "partitions": {
            key: {
                "uuid": e.uuid,
                "fingerprint": e.fingerprint,
                "rows": e.rows,
                "bytes": sizes[e.uuid + e.fingerprint],
            }
            for key, e in sorted(live.partitions.items())
        },
    }


def check(condition: bool, message: str) -> None:
    """A benchmark that measured something broken must not write a result."""
    if not condition:
        raise SystemExit(f"benchmark failed: {message}")


def fresh(path: Path) -> Path:
    if path.exists():
        if not (path / MARKER).exists():
            raise SystemExit(f"{path} exists and was not made by this benchmark; choose another --work")
        shutil.rmtree(path)
    path.mkdir(parents=True)
    (path / MARKER).touch()
    return path


def machine() -> dict:
    def sysctl(name: str) -> str:
        return subprocess.run(["sysctl", "-n", name], capture_output=True, text=True).stdout.strip()

    if sys.platform == "darwin":
        return {
            "cpu": sysctl("machdep.cpu.brand_string"),
            "cores": int(sysctl("hw.ncpu")),
            "memory_gb": round(int(sysctl("hw.memsize")) / 2**30),
            "os": f"macOS {platform.mac_ver()[0]}",
        }
    return {"cpu": platform.processor(), "cores": os.cpu_count(), "os": platform.platform()}


def commit() -> str:
    sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True)
    dirty = subprocess.run(["git", "status", "--porcelain", "src"], cwd=ROOT, capture_output=True, text=True)
    return sha.stdout.strip() + ("-dirty" if dirty.stdout.strip() else "")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--kill-after", type=int, default=16, help="partitions the killed run finishes")
    parser.add_argument("--work", type=Path, default=Path.home() / "ghcn-bench")
    parser.add_argument("--keep", action="store_true", help="keep the data directories")
    args = parser.parse_args()
    work = fresh(args.work.expanduser())
    started_at = dt.datetime.now(dt.UTC)

    print("1. clean backfill", file=sys.stderr)
    clean = work / "clean"
    clean_steps = [ghcn(clean, "capture"), ghcn(clean, "publish")]
    clean_result = captured(clean)

    print(f"2. killed after {args.kill_after} partitions, then resumed", file=sys.stderr)
    resumed = work / "resumed"
    killed = ghcn(resumed, "capture", kill_at=f"capture:after:{args.kill_after}")
    assert killed["exit"] == -9, f"the run was not killed: {killed}"
    rerun = ghcn(resumed, "capture")
    rerun_outcomes = outcomes(resumed, 1)
    resumed_steps = [killed, rerun, ghcn(resumed, "publish")]
    resumed_result = captured(resumed)
    clean_parts, resumed_parts = clean_result["partitions"], resumed_result["partitions"]
    check(all(s["exit"] == 0 for s in clean_steps + resumed_steps[1:]), "a step exited nonzero")
    check(sorted(clean_parts) == sorted(resumed_parts), "the two runs published different partitions")
    # The rerun must skip what the killed run finished and download only the rest.
    check(
        rerun_outcomes
        == {"same_generation": args.kill_after, "baseline": len(clean_parts) - args.kill_after},
        f"the rerun did not resume where the killed run stopped: {rerun_outcomes}",
    )
    same_uuid = [p for p in clean_parts if resumed_parts[p]["uuid"] == clean_parts[p]["uuid"]]
    agree = [p for p in same_uuid if resumed_parts[p]["fingerprint"] == clean_parts[p]["fingerprint"]]
    check(
        agree == same_uuid, f"same generation, different fingerprints: {sorted(set(same_uuid) - set(agree))}"
    )

    print("3. idle nightly", file=sys.stderr)
    idle = ghcn(clean, "nightly")
    idle_outcomes = outcomes(clean, 1)

    partitions = clean_result["partitions"]
    result = {
        "benchmark": "backfill",
        "started_at": started_at.isoformat(timespec="seconds"),
        "machine": machine(),
        "software": {
            "commit": commit(),
            "python": platform.python_version(),
            **{p: version(p) for p in ("duckdb", "dbt-core", "dbt-duckdb", "pyarrow", "boto3")},
        },
        "clean": {
            "partitions": len(partitions),
            "rows": sum(p["rows"] for p in partitions.values()),
            "downloaded_bytes": sum(p["bytes"] for p in partitions.values()),
            "seconds": round(sum(s["seconds"] for s in clean_steps), 1),
            "peak_gb": max(s["peak_gb"] for s in clean_steps),
            "steps": clean_steps,
            "published_version": clean_result["version"],
        },
        "resumed": {
            "killed_after_partitions": args.kill_after,
            # The killed run's finished partitions are skipped (same_generation: nothing downloaded); only the
            # ones it never reached are downloaded (baseline).
            "rerun_outcomes": rerun_outcomes,
            "rerun_skipped": rerun_outcomes.get("same_generation", 0),
            "rerun_downloaded": rerun_outcomes.get("baseline", 0),
            # Partitions where both runs saw the same NOAA generation, and how many have equal fingerprints.
            "same_generation_as_clean_run": len(same_uuid),
            "fingerprints_equal_to_clean_run": len(agree),
            "published_version": resumed_result["version"],
            "steps": resumed_steps,
        },
        "idle_nightly": {"seconds": idle["seconds"], "outcomes": idle_outcomes, "exit": idle["exit"]},
        # The exact NOAA inputs behind these numbers: generation UUIDs and our logical fingerprints.
        "inputs": partitions,
    }
    out = ROOT / "results" / f"backfill-{started_at:%Y%m%d}-{_slug(result['machine']['cpu'])}.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(f"wrote {out.relative_to(ROOT)}", file=sys.stderr)
    if not args.keep:
        shutil.rmtree(work)


def _slug(cpu: str) -> str:
    return "-".join(w.lower() for w in cpu.replace("(R)", "").split() if w.isalnum()) or "unknown"


if __name__ == "__main__":
    main()
