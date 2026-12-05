"""Builds one version's marts.duckdb with dbt and reports which data tests failed.

dbt runs in a child process. In-process, dbt-duckdb keeps its connection to the database it built open, so
the same process could not reopen marts.duckdb read-only afterwards, and dbt's global state would carry over
between builds. A child process releases everything when it exits. Its results come from run_results.json.

The dbt project ships inside this package (dbt_project/), so the installed `ghcn` command can run it from
launchd. Its target, logs and the database it builds all live in the data directory.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import faults
from .published import Manifest, name
from .store import held_locks

PROJECT = Path(__file__).parent / "dbt_project"
RUN_DBT = "import sys; from dbt.cli.main import cli; sys.exit(cli())"


@dataclass
class Build:
    success: bool
    seconds: float
    # Tests that failed at severity error, or models that broke.
    failures: list[str] = field(default_factory=list)
    # Tests at severity warn that found rows.
    warnings: list[str] = field(default_factory=list)
    log: Path | None = None


def _sql_list(paths: list[Path]) -> str:
    quoted = ", ".join("'" + str(p).replace("'", "''") + "'" for p in paths)
    return f"[{quoted}]"


def build(root: Path, manifest: Manifest) -> Build:
    target = manifest.marts(root)
    if target.parent.exists():  # left by an interrupted build of this same version
        shutil.rmtree(target.parent)
    target.parent.mkdir(parents=True)
    variables = {
        "partitions": [
            {"year": e.year, "element": e.element, "files_sql": _sql_list([root / f for f in e.files])}
            for e in sorted(manifest.partitions.values(), key=lambda e: (e.year, e.element))
        ],
        "stations_sql": _sql_list([root / manifest.stations["path"]]) if manifest.stations else None,
    }
    work = root / "dbt"
    results_file = work / "target" / "run_results.json"
    results_file.unlink(missing_ok=True)
    log = work / "logs" / f"build-{name(manifest.version)}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with open(log, "w") as out, subprocess.Popen(
        [
            sys.executable, "-c", RUN_DBT, "build",
            "--project-dir", str(PROJECT),
            "--profiles-dir", str(PROJECT),
            "--target-path", str(work / "target"),
            "--log-path", str(work / "logs"),
            "--vars", json.dumps(variables),
            "--no-use-colors",
        ],
        env={**os.environ, "GHCN_MARTS_PATH": str(target), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"},
        stdout=out,
        stderr=subprocess.STDOUT,
        pass_fds=held_locks(),  # if this process is killed, the writer lock stays held until dbt exits
    ) as process:  # fmt: skip
        faults.point("publish:marts_started")
        process.wait()
    seconds = round(time.monotonic() - started, 1)

    failures, warnings = [], []
    if results_file.exists():
        for r in json.loads(results_file.read_text())["results"]:
            label = f"{r['unique_id'].split('.')[-1]}: {r.get('message') or r['status']}"
            if r["status"] in ("fail", "error"):
                failures.append(label)
            elif r["status"] == "warn":
                warnings.append(label)
    if process.returncode != 0 and not failures:
        failures.append(f"dbt exited {process.returncode}; see {log}")
    return Build(process.returncode == 0 and not failures, seconds, failures, warnings, log)
