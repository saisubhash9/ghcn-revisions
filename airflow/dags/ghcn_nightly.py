"""The nightly pipeline as an Airflow 3 DAG: plan → one capture per partition (mapped) → publish.

Airflow stays thin. Every task runs the `ghcn` CLI, which does the work and owns all state, so the DAG and the
launchd job are interchangeable. What Airflow adds is per-partition retries and history: a partition NOAA is
still rewriting fails alone and is retried 20 minutes later, while the others go ahead.

  - Captures run one at a time (max_active_tis_per_dagrun=1): the CLI allows one writer per data directory.
    A capture that finds the lock taken (a manual run, or launchd) exits 3 and fails the try; it is retried.
  - publish runs once every capture has finished, failed or not (trigger rule all_done). One poison partition
    must not hold back the others; its failure still marks the DAG run failed, so someone looks at it.

Settings, from the worker's environment:
  GHCN_BIN       how to run the CLI (default "ghcn", the uv tool scripts/install-capture.sh installs)
  GHCN_DATA_DIR  the data directory (default ~/ghcn-data), read by the CLI itself
  GHCN_RETRIES   retries per task (default 2; the end-to-end test sets 0)
Params (Trigger DAG w/ config): years, elements (default: the CLI's, 2016 to now × TMAX/TMIN/PRCP) and
capture_options, extra CLI flags such as "--settle-minutes 0" for a test against a fake NOAA.
"""

from __future__ import annotations

import datetime as dt
import os
import shlex
import subprocess

import pendulum
from airflow.sdk import Param, TriggerRule, dag, get_current_context, task

GHCN = shlex.split(os.environ.get("GHCN_BIN", "ghcn"))
RETRIES = int(os.environ.get("GHCN_RETRIES", "2"))
LOCK_TAKEN = 3  # the CLI's exit code when another run holds the writer lock


class GhcnFailed(Exception):
    pass


def ghcn(*args: str) -> str:
    """Runs one CLI command, streams its output into the task log, and fails the try on a nonzero exit."""
    done = subprocess.run([*GHCN, *args], capture_output=True, text=True)
    print(done.stdout, end="")
    print(done.stderr, end="")
    if done.returncode == LOCK_TAKEN:
        raise GhcnFailed("another ghcn run holds the writer lock; retrying later")
    if done.returncode != 0:
        raise GhcnFailed(f"ghcn {args[0]} exited {done.returncode}")
    return done.stdout


@dag(
    dag_id="ghcn_nightly",
    schedule="15 22 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/New_York"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": RETRIES, "retry_delay": dt.timedelta(minutes=20)},
    params={
        "years": Param("", type="string", description="e.g. 2016-2026; empty for the CLI default"),
        "elements": Param("", type="string", description="e.g. TMAX,PRCP; empty for the CLI default"),
        "capture_options": Param("", type="string", description="extra flags for ghcn capture"),
    },
    tags=["ghcn"],
)
def ghcn_nightly():
    @task
    def plan(params: dict) -> list[str]:
        """The partitions to check tonight, from the CLI itself, so the DAG never disagrees with launchd."""
        selection = []
        if params["years"]:
            selection += ["--years", params["years"]]
        if params["elements"]:
            selection += ["--elements", params["elements"]]
        return [line.split("\t")[0] for line in ghcn("partitions", *selection).splitlines()]

    @task(max_active_tis_per_dagrun=1, map_index_template="{{ partition }}")
    def capture(partition: str, params: dict) -> None:
        get_current_context()["partition"] = partition  # names the mapped task in the UI: "2024/TMAX"
        year, element = partition.split("/")
        # --retries 1: Airflow owns the retries, so a torn partition fails this try and comes back later.
        options = shlex.split(params["capture_options"])
        ghcn("capture", "--years", year, "--elements", element, "--retries", "1", *options)

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def publish() -> None:
        ghcn("publish")

    capture.expand(partition=plan()) >> publish()


ghcn_nightly()
