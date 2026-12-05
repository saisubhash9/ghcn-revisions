"""`make demo`: the whole pipeline, offline, on a real slice of NOAA's data, through four scripted nights.

A local stand-in for NOAA's bucket (moto) serves demo/sample/: 90,993 real readings of 8 stations, 2016 to
2026, exactly as NOAA published them. The real `ghcn nightly` command runs against it once per night:

  night 1  NOAA publishes the data                 → every partition captured, v000001 published (baseline)
  night 2  NOAA rewrites every file, same rows     → all renamed, nothing published (G2)
  night 3  NOAA revises four readings              → v000002, with exactly four audit rows (G3)
           (scripted for the demo, not real NOAA revisions: one corrected value, one newly flagged reading,
           one late report, one withdrawn reading)
  night 4  NOAA publishes half of 2026/PRCP        → held back (a likely partial publish); readers stay on v2

Then the API is queried. Everything deterministic is written to results/demo.json, and the run fails if it
differs from the committed copy: a stranger's checkout must reproduce it exactly.

  uv run python demo/run.py                 run and compare with results/demo.json
  uv run python demo/run.py --update        run and rewrite results/demo.json
  uv run python demo/run.py --serve         run into .demo-data/, then serve the API and chart on :8000
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import warnings
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

with warnings.catch_warnings():  # Starlette suggests its own httpx fork for TestClient; plain httpx works
    warnings.simplefilter("ignore")
    from fastapi.testclient import TestClient

from ghcn_revisions import fake_noaa, published
from ghcn_revisions.api import create_app
from ghcn_revisions.partitions import Partition

HERE = Path(__file__).resolve().parent
SAMPLE = HERE / "sample"
RESULT = HERE.parent / "results" / "demo.json"
YEARS = "2016-2026"

# Night 3's scripted revisions: (partition, station, date, what NOAA does).
ATLANTA, MIAMI, DENVER, SEATTLE = "USW00013874", "USW00012839", "USW00003017", "USW00024233"
REVISIONS = [
    (Partition(2025, "TMAX"), ATLANTA, "20250714", "correct 36.1 °C to 35.0 °C"),
    (Partition(2026, "PRCP"), MIAMI, "20260620", "flag its 14.2 mm as an outlier (Q flag O)"),
    (Partition(2026, "TMIN"), DENVER, "20261202", "add a late report of -6.1 °C"),
    (Partition(2026, "TMAX"), SEATTLE, "20260310", "withdraw it"),
]


def load_sample() -> dict[Partition, pa.Table]:
    tables = {}
    for path in sorted(SAMPLE.glob("YEAR=*/ELEMENT=*/part.parquet")):
        year = int(path.parent.parent.name.split("=")[1])
        tables[Partition(year, path.parent.name.split("=")[1])] = pq.read_table(path)
    return tables


def revise(tables: dict[Partition, pa.Table]) -> dict[Partition, pa.Table]:
    out = dict(tables)
    for partition, station, date, _ in REVISIONS:
        rows = out[partition].to_pylist()
        match = [i for i, r in enumerate(rows) if r["ID"] == station and r["DATE"] == date]
        if partition.element == "TMIN":  # a late report: the reading must not exist yet
            assert not match, f"{station} {date} already in the sample"
            rows.append({"ID": station, "DATE": date, "DATA_VALUE": -61, "M_FLAG": None, "Q_FLAG": None,
                         "S_FLAG": "W", "OBS_TIME": "2400"})  # fmt: skip
        else:
            assert len(match) == 1, f"{station} {date} not in the sample"
            row = rows[match[0]]
            if partition.element == "TMAX" and partition.year == 2025:
                row["DATA_VALUE"] -= 11
            elif partition.element == "PRCP":
                assert not row["Q_FLAG"], "already flagged"
                row["Q_FLAG"] = "O"
            else:
                del rows[match[0]]
        out[partition] = pa.Table.from_pylist(rows, schema=tables[partition].schema)
    return out


def nightly(url: str, data: Path) -> int:
    env = {**os.environ, fake_noaa.ENDPOINT_VARIABLE: url}
    env.pop("GHCN_KILL_AT", None)
    args = [
        "nightly",
        "--data-dir",
        str(data),
        "--years",
        YEARS,
        "--settle-minutes",
        "0",
        "--retry-wait",
        "0",
    ]
    done = subprocess.run(
        [sys.executable, "-m", "ghcn_revisions.cli", *args], env=env, capture_output=True, text=True
    )
    if done.returncode not in (0, 1):
        sys.exit(f"ghcn nightly failed:\n{done.stdout}\n{done.stderr}")
    return done.returncode


def night_summary(data: Path, exit_code: int) -> dict:
    with duckdb.connect(str(data / "state.duckdb"), read_only=True) as db:
        run_id = db.execute("SELECT max(run_id) FROM runs").fetchone()[0]
        outcomes = dict(
            db.execute(
                "SELECT outcome, count(*) FROM checks WHERE run_id = ? GROUP BY 1 ORDER BY 1", [run_id]
            ).fetchall()
        )
        held = db.execute(
            "SELECT year || '/' || element FROM publishes WHERE kind = 'held' ORDER BY version DESC LIMIT 1"
        ).fetchall()
    live = published.current(data)
    return {
        "exit": exit_code,
        "outcomes": outcomes,
        "live_version": published.name(live.version),
        "live_changes": live.changes,
        "held_back": [h[0] for h in held],
    }


def api_checks(data: Path) -> dict:
    with TestClient(create_app(data)) as api:
        snapshot = api.get("/api/snapshot").json()
        atlanta = api.get(
            f"/api/stations/{ATLANTA}/series", params={"start": "2025-07-14", "end": "2025-07-14"}
        ).json()
        audit = api.get("/api/versions/v000002/changes").json()["changes"]
        old = api.get(
            f"/api/stations/{ATLANTA}/series",
            params={"at": "v000001", "start": "2025-07-14", "end": "2025-07-14"},
        )
    return {
        "snapshot": {
            k: snapshot[k] for k in ("version", "partitions", "rows", "stations", "newest_observation")
        },
        "atlanta_2025_07_14_tmax": {
            "v000001": old.json()["days"][0]["tmax"],
            "v000002": atlanta["days"][0]["tmax"],
        },
        "audit_v000002": [
            {
                k: a[k]
                for k in (
                    "year",
                    "element",
                    "station_id",
                    "obs_date",
                    "kind",
                    "old_value",
                    "new_value",
                    "old_q_flag",
                    "new_q_flag",
                )
            }
            for a in audit
        ],  # fmt: skip
    }


def run(data: Path) -> dict:
    tables = load_sample()
    lines = (SAMPLE / "ghcnd-stations.txt").read_text().splitlines()
    nights = {}
    with fake_noaa.serve() as (url, noaa):
        noaa.put_stations(lines)
        plan = [
            ("1: NOAA publishes the data", tables, 1),
            ("2: NOAA rewrites every file, same rows", tables, 2),
            ("3: NOAA revises four readings (scripted)", revise(tables), 1),
        ]
        for title, version, files in plan:
            for partition, table in version.items():
                noaa.publish(partition, table, files=files)
            nights[title] = night_summary(data, nightly(url, data))
            print(f"night {title}: {nights[title]['outcomes']} → live {nights[title]['live_version']}")
        title = "4: NOAA publishes half of 2026/PRCP"
        partial = Partition(2026, "PRCP")
        revised = revise(tables)
        noaa.publish(partial, revised[partial].slice(0, revised[partial].num_rows // 2))
        nights[title] = night_summary(data, nightly(url, data))
        print(f"night {title}: {nights[title]['outcomes']} → live {nights[title]['live_version']}, held back "
              f"{nights[title]['held_back']}")  # fmt: skip
    sample_rows = sum(t.num_rows for t in tables.values())
    flagged = sum(
        pc.sum(pc.not_equal(pc.fill_null(t["Q_FLAG"], ""), "")).as_py() or 0 for t in tables.values()
    )
    return {
        "demo": "four scripted nights on a real slice of NOAA GHCN-Daily (night 3's revisions are scripted)",
        "sample": {
            "stations": len(lines),
            "partitions": len(tables),
            "rows": sample_rows,
            "noaa_flagged": flagged,
        },
        "revisions_scripted": [
            {"partition": str(p), "station": s, "date": d, "change": c} for p, s, d, c in REVISIONS
        ],
        "nights": nights,
        "api": api_checks(data),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--update", action="store_true", help="rewrite results/demo.json")
    parser.add_argument(
        "--serve", action="store_true", help="keep the data in .demo-data and serve it on :8000"
    )
    args = parser.parse_args()
    data = HERE.parent / ".demo-data" if args.serve else Path(tempfile.mkdtemp(prefix="ghcn-demo-")) / "data"
    shutil.rmtree(data, ignore_errors=True)
    try:
        result = json.loads(json.dumps(run(data), default=str))
    finally:
        if not args.serve:
            shutil.rmtree(data.parent, ignore_errors=True)
    text = json.dumps(result, indent=2) + "\n"
    if args.update or not RESULT.exists():
        RESULT.parent.mkdir(exist_ok=True)
        RESULT.write_text(text)
        print(f"wrote {RESULT.relative_to(HERE.parent)}")
    elif json.loads(RESULT.read_text()) != result:
        diff = Path(tempfile.gettempdir()) / "ghcn-demo.json"
        diff.write_text(text)
        sys.exit(f"the demo did NOT reproduce {RESULT.relative_to(HERE.parent)}: compare it with {diff}")
    else:
        print(f"reproduced {RESULT.relative_to(HERE.parent)} exactly")
    if args.serve:
        print("serving the demo's published data on http://127.0.0.1:8000 (Ctrl-C to stop)")
        subprocess.run(
            [sys.executable, "-m", "ghcn_revisions.cli", "serve", "--data-dir", str(data), "--port", "8000"]
        )


if __name__ == "__main__":
    main()
