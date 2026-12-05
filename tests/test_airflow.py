"""The Airflow DAG end to end: Airflow runs it against a fake NOAA where one partition breaks the contract.
The other partitions must be captured and published, and only the poison partition's task may fail.

Needs an Airflow installation (kept apart from this project's environment, see airflow/requirements.txt):
  make airflow-test        or        GHCN_AIRFLOW=/path/to/bin/airflow uv run pytest tests/test_airflow.py
"""

import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
from conftest import rows, stations_for

from ghcn_revisions import fake_noaa, published
from ghcn_revisions.fake_noaa import station_line
from ghcn_revisions.partitions import Partition

AIRFLOW = os.environ.get("GHCN_AIRFLOW")
DAGS = Path(__file__).resolve().parent.parent / "airflow" / "dags"
pytestmark = pytest.mark.skipif(not AIRFLOW, reason="set GHCN_AIRFLOW to an airflow executable")


def test_one_poison_partition_fails_alone_and_the_rest_are_published(tmp_path):
    home, data = tmp_path / "airflow", tmp_path / "data"
    with fake_noaa.serve() as (url, noaa):
        tmax = rows(2024, value=150)
        noaa.publish(Partition(2024, "TMAX"), tmax)
        noaa.publish(Partition(2024, "TMIN"), rows(2024, value=50))
        poison = rows(2024, value=30)
        poison.append(dict(poison[0]))  # a duplicate (station, day): the contract rejects the partition
        noaa.publish(Partition(2024, "PRCP"), poison)
        noaa.put_stations([station_line(s) for s in stations_for(tmax)])
        env = {
            **os.environ,
            "AIRFLOW_HOME": str(home),
            "AIRFLOW__CORE__DAGS_FOLDER": str(DAGS),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "GHCN_BIN": f"{sys.executable} -m ghcn_revisions.cli",
            "GHCN_DATA_DIR": str(data),
            "GHCN_S3_ENDPOINT_URL": url,
            "GHCN_RETRIES": "0",
        }
        conf = {"years": "2024", "capture_options": "--settle-minutes 0 --retry-wait 0"}

        def airflow(*args):
            return subprocess.run([AIRFLOW, *args], env=env, capture_output=True, text=True, timeout=600)

        assert airflow("db", "migrate").returncode == 0
        run = airflow("dags", "test", "ghcn_nightly", "--conf", json.dumps(conf))

    with sqlite3.connect(home / "airflow.db") as db:
        states = dict(
            db.execute(
                "SELECT task_id || coalesce('[' || rendered_map_index || ']', ''), state FROM task_instance"
            ).fetchall()
        )
    assert states == {
        "plan": "success",
        "capture[2024/PRCP]": "failed",
        "capture[2024/TMAX]": "success",
        "capture[2024/TMIN]": "success",
        "publish": "success",
    }, run.stdout[-3000:] + run.stderr[-3000:]
    live = published.current(data)
    assert sorted(live.partitions) == ["2024/TMAX", "2024/TMIN"]
    with duckdb.connect(str(data / "state.duckdb"), read_only=True) as db:
        assert db.execute("SELECT outcome FROM checks WHERE element = 'PRCP'").fetchall() == [("rejected",)]
