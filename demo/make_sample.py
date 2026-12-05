"""How demo/sample/ was made (run once, 2026-12-05; kept so the sample can be checked and rebuilt).

A real slice of NOAA's data: every TMAX, TMIN and PRCP reading of 8 stations, 2016 to 2026, taken from the
published version of a real capture, plus those stations' lines from NOAA's ghcnd-stations.txt. Rows keep
NOAA's exact values and flags. One Parquet file per partition, laid out like the bucket.

  uv run python demo/make_sample.py [--data-dir ~/ghcn-data]
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import duckdb

from ghcn_revisions import published
from ghcn_revisions.bucket import S3Bucket
from ghcn_revisions.stations import KEY

STATIONS = {
    "USW00013874": "Atlanta",
    "USW00094728": "New York (Central Park)",
    "USW00094846": "Chicago O'Hare",
    "USW00023174": "Los Angeles",
    "USW00024233": "Seattle-Tacoma",
    "USW00003017": "Denver",
    "USW00012839": "Miami",
    "AYM00089606": "Vostok, Antarctica (gaps in winter: a real feature of the data)",
}
OUT = Path(__file__).parent / "sample"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=Path.home() / "ghcn-data")
    root = parser.parse_args().data_dir
    live = published.current(root)
    shutil.rmtree(OUT, ignore_errors=True)
    ids = sorted(STATIONS)
    with duckdb.connect() as db:
        for _, entry in sorted(live.partitions.items()):
            target = OUT / f"YEAR={entry.year}" / f"ELEMENT={entry.element}" / "part.parquet"
            target.parent.mkdir(parents=True)
            files = [str(root / f) for f in entry.files]
            db.execute(
                f"""COPY (SELECT * FROM read_parquet($files) WHERE ID IN (SELECT unnest($ids::VARCHAR[]))
                          ORDER BY ID, DATE)
                      TO '{target}' (FORMAT parquet, COMPRESSION zstd)""",
                {"files": files, "ids": ids},
            )
    bucket = S3Bucket()
    listed = [o for o in bucket.list(KEY) if o.key == KEY][0]
    lines = bucket.get(KEY, listed.etag).decode("ascii").splitlines()
    (OUT / KEY).write_text("\n".join(line for line in lines if line[:11] in STATIONS) + "\n")
    size = sum(f.stat().st_size for f in OUT.rglob("*") if f.is_file())
    print(f"wrote {OUT} ({size / 1e6:.2f} MB)")


if __name__ == "__main__":
    main()
