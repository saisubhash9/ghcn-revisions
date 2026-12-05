"""Real crashes. A `ghcn nightly` process is SIGKILLed at each crash point (faults.py), then run again.
It must end in exactly the state an uninterrupted run reaches: the same live partitions and files, the same
audit rows, no pending version, nothing left in staging. Readers stay on the old version until the swap."""

import os
import shutil
import signal
import subprocess
import sys
import time

import duckdb
import pytest
from conftest import rows, stations_for

from ghcn_revisions import fake_noaa, published
from ghcn_revisions.fake_noaa import station_line
from ghcn_revisions.partitions import Partition
from ghcn_revisions.store import AnotherRunActive, held_locks, writer_lock

TMAX, PRCP = Partition(2024, "TMAX"), Partition(2024, "PRCP")
# Each crash point, and what the rerun must do: the version that ends up live, and how many it rolled back.
KILL_POINTS = {
    "capture:downloaded": (2, 0),  # nothing was published: the rerun captures and publishes v2
    "capture:promoted": (2, 0),
    "capture:after:1": (2, 0),
    "publish:after_audit": (3, 1),  # v2 was pending and never live: rolled back, republished as v3
    "publish:after_manifest": (3, 1),
    "publish:marts_started": (3, 1),
    "publish:after_marts": (3, 1),
    "publish:after_swap": (2, 0),  # v2 was already live: kept and marked published, never rebuilt
}


def ghcn(url, root, *args, kill_at=None):
    env = {**os.environ, "GHCN_S3_ENDPOINT_URL": url, "GHCN_DATA_DIR": str(root)}
    env.pop("GHCN_KILL_AT", None)
    if kill_at:
        env["GHCN_KILL_AT"] = kill_at
    selection = ["--years", "2024", "--elements", "TMAX,PRCP", "--retry-wait", "0", "--settle-minutes", "0"]
    return subprocess.run(
        [sys.executable, "-m", "ghcn_revisions.cli", *args, *selection],
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )


def state(root):
    """Everything a rerun must reproduce. Version numbers are left out: a rolled-back version uses one up."""
    live = published.current(root)
    with duckdb.connect(str(root / "state.duckdb"), read_only=True) as db:
        audit = sorted(db.execute("SELECT * EXCLUDE (version) FROM changes").fetchall(), key=str)
        statuses = db.execute("SELECT status, count(*) FROM versions GROUP BY 1 ORDER BY 1").fetchall()
    with duckdb.connect(str(live.marts(root)), read_only=True) as db:
        clean = db.execute("SELECT count(*), sum(round(value * 10)::BIGINT) FROM obs_clean").fetchone()
    return {
        "partitions": {k: (e.uuid, e.fingerprint, e.files) for k, e in live.partitions.items()},
        "stations": live.stations,
        "audit": audit,
        "pending": dict(statuses).get("pending", 0),
        "clean": clean,
        "staging": sorted(p.name for p in (root / "staging").glob(".tmp-*")),
        "temp_files": sorted(str(p.relative_to(root)) for p in (root / "published").rglob("*.tmp")),
    }


@pytest.fixture(scope="module")
def nights(tmp_path_factory):
    """Night 1 published a baseline (v1). NOAA then corrected both partitions. `reference` is night 2 run
    without interruption; `before` is the state after night 1, copied for each crash."""
    with fake_noaa.serve() as (url, noaa):
        tmax, prcp = rows(2024, value=150), rows(2024, value=30)
        noaa.publish(TMAX, tmax)
        noaa.publish(PRCP, prcp)
        noaa.put_stations([station_line(s) for s in stations_for(tmax)])
        before = tmp_path_factory.mktemp("night1") / "data"
        assert ghcn(url, before, "nightly").returncode == 0

        tmax[5]["DATA_VALUE"] = 251  # a correction
        tmax[6]["Q_FLAG"] = "X"  # NOAA flags a value as failed
        del tmax[8]  # and withdraws one
        prcp[0]["DATA_VALUE"] = 31
        noaa.publish(TMAX, tmax)
        noaa.publish(PRCP, prcp)
        reference = tmp_path_factory.mktemp("reference") / "data"
        shutil.copytree(before, reference)
        assert ghcn(url, reference, "nightly").returncode == 0
        yield {"url": url, "before": before, "reference": state(reference)}


@pytest.mark.parametrize("point", list(KILL_POINTS))
def test_a_run_killed_at_any_point_recovers_to_the_same_state(nights, point, tmp_path):
    root = tmp_path / "data"
    shutil.copytree(nights["before"], root)

    killed = ghcn(nights["url"], root, "nightly", kill_at=point)

    assert killed.returncode == -signal.SIGKILL, killed.stderr  # it really died at that point
    # Readers stay on v1 until the swap; after it, the new version is already whole.
    assert published.current_version(root) == (2 if point == "publish:after_swap" else 1)
    if point == "publish:marts_started":
        # dbt outlives its killed parent and still holds the writer lock (dbt alone takes over a second to
        # start), so no new run can roll back or rebuild the version it is writing.
        with pytest.raises(AnotherRunActive), writer_lock(root):
            pass

    deadline = time.monotonic() + 120
    while (rerun := ghcn(nights["url"], root, "nightly")).returncode == 3:  # a killed run's dbt still runs
        assert time.monotonic() < deadline, "the writer lock was never released"
        time.sleep(0.5)

    assert rerun.returncode == 0, rerun.stderr
    assert state(root) == nights["reference"]
    live, rolled_back = KILL_POINTS[point]
    with duckdb.connect(str(root / "state.duckdb"), read_only=True) as db:
        statuses = db.execute("SELECT version, status FROM versions ORDER BY version").fetchall()
    assert published.current_version(root) == live
    assert [v for v, status in statuses if status == "rolled_back"] == ([2] if rolled_back else [])
    assert dict(statuses)[live] == "published"
    assert manifests(root) == published_names(statuses)  # no manifest of a version that never went live


def manifests(root):
    return sorted(p.stem for p in (root / "published" / "manifests").glob("*.json"))


def published_names(statuses):
    return sorted(published.name(v) for v, status in statuses if status == "published")


def test_a_run_killed_while_recovering_from_a_kill_still_recovers(nights, tmp_path):
    """A crash, then a second crash inside the recovery's rollback (files deleted, status not yet
    changed). The third run must finish the rollback: no ghost manifest of a version that never went live."""
    root = tmp_path / "data"
    shutil.copytree(nights["before"], root)

    first = ghcn(nights["url"], root, "nightly", kill_at="publish:after_marts")  # v2 pending, never live
    second = ghcn(nights["url"], root, "nightly", kill_at="publish:rollback_files_removed")
    third = ghcn(nights["url"], root, "nightly")

    assert (first.returncode, second.returncode, third.returncode) == (-9, -9, 0), third.stderr
    assert state(root) == nights["reference"]
    with duckdb.connect(str(root / "state.duckdb"), read_only=True) as db:
        statuses = db.execute("SELECT version, status FROM versions ORDER BY version").fetchall()
    assert statuses == [(1, "published"), (2, "rolled_back"), (3, "published")]
    assert manifests(root) == published_names(statuses) == ["v000001", "v000003"]
    assert not published.audit_path(root, 2).exists()
    assert len(nights["reference"]["audit"]) == 4  # 1 value, 1 flag, 1 withdrawal, 1 PRCP value: once each


def test_a_killed_runs_dbt_child_keeps_the_writer_lock_until_it_exits(tmp_path):
    """Why the rerun above may see exit 3: the lock belongs to the open file, and dbt inherits it."""
    root = tmp_path / "data"
    parent = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import os, signal, subprocess, sys; from pathlib import Path\n"
            "from ghcn_revisions.store import writer_lock, held_locks\n"
            "with writer_lock(Path(sys.argv[1])):\n"
            "    child = subprocess.Popen(['sleep', '60'], pass_fds=held_locks())\n"
            "    print(child.pid, flush=True)\n"
            "    os.kill(os.getpid(), signal.SIGKILL)\n",
            str(root),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    child = int(parent.stdout.readline())
    assert parent.wait() == -signal.SIGKILL
    try:
        with pytest.raises(AnotherRunActive), writer_lock(root):
            pass  # the parent is dead, but its child still holds the lock
    finally:
        os.kill(child, signal.SIGKILL)

    deadline = time.monotonic() + 10
    while True:  # the orphaned child is reaped by the system, not by us: wait for its descriptor to close
        try:
            with writer_lock(root):
                assert held_locks()
            break
        except AnotherRunActive:
            assert time.monotonic() < deadline, "the lock outlived the child"
            time.sleep(0.05)
