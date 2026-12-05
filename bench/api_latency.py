"""API latency on the real published data: results/api-latency-<date>-<machine>.json.

Serves the live version of a data directory with the real server (uvicorn, one process), then requests the
full 2016-to-now daily series of 100 stations, chosen evenly from those with the longest records: once one at
a time, then from 4 clients at once. The series endpoint scans one version's views over every partition's
Parquet files (about 217 million rows), so this is the cost of not materializing a per-station table.

  uv run python bench/api_latency.py [--data-dir ~/ghcn-data]
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import socket
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from importlib.metadata import version
from pathlib import Path

import duckdb
import httpx
import uvicorn

sys.path.insert(0, str(Path(__file__).parent))
from backfill import ROOT, _slug, commit, machine  # noqa: E402

from ghcn_revisions import published  # noqa: E402
from ghcn_revisions.api import create_app  # noqa: E402


def percentiles(seconds: list[float]) -> dict:
    ms = sorted(s * 1000 for s in seconds)
    q = statistics.quantiles(ms, n=100)
    return {
        "requests": len(ms),
        "p50_ms": round(q[49], 1),
        "p95_ms": round(q[94], 1),
        "max_ms": round(ms[-1], 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--data-dir", type=Path, default=Path.home() / "ghcn-data")
    parser.add_argument("--stations", type=int, default=100)
    args = parser.parse_args()
    root = args.data_dir.expanduser()
    started_at = dt.datetime.now(dt.UTC)
    live = published.current(root)
    with duckdb.connect(str(live.marts(root)), read_only=True) as db:
        long_records = [
            r[0]
            for r in db.execute(
                """SELECT station_id FROM stations_observed WHERE tmax_days >= 3500 AND prcp_days >= 3500
                    ORDER BY station_id"""
            ).fetchall()
        ]
    step = max(1, len(long_records) // args.stations)
    stations = long_records[::step][: args.stations]

    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(root), port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)
    url = f"http://127.0.0.1:{port}"

    def fetch(client: httpx.Client, station: str) -> tuple[float, int]:
        started = time.perf_counter()
        response = client.get(f"/api/stations/{station}/series")
        response.raise_for_status()
        return time.perf_counter() - started, len(response.json()["days"])

    with httpx.Client(base_url=url, timeout=60) as client:
        for station in stations[:5]:  # warm up: open the marts, read Parquet footers once
            fetch(client, station)
        sequential = [fetch(client, s) for s in stations]
    with ThreadPoolExecutor(4) as pool:
        clients = [httpx.Client(base_url=url, timeout=60) for _ in range(4)]
        concurrent = list(pool.map(lambda i: fetch(clients[i % 4], stations[i]), range(len(stations))))
        for c in clients:
            c.close()
    server.should_exit = True

    result = {
        "benchmark": "api_latency",
        "started_at": started_at.isoformat(timespec="seconds"),
        "machine": machine(),
        "software": {"commit": commit(), **{p: version(p) for p in ("duckdb", "fastapi", "uvicorn")}},
        "version_served": published.name(live.version),
        "rows_in_version": sum(e.rows for e in live.partitions.values()),
        "request": "GET /api/stations/{id}/series (every day since 2016: TMAX, TMIN, PRCP, flagged readings)",
        "stations": len(stations),
        "days_per_series_median": statistics.median(n for _, n in sequential),
        "one_client": percentiles([s for s, _ in sequential]),
        "four_clients": percentiles([s for s, _ in concurrent]),
    }
    out = ROOT / "results" / f"api-latency-{started_at:%Y%m%d}-{_slug(result['machine']['cpu'])}.json"
    out.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({k: result[k] for k in ("one_client", "four_clients", "days_per_series_median")}))
    print(f"wrote {out.relative_to(ROOT)}", file=sys.stderr)


if __name__ == "__main__":
    main()
