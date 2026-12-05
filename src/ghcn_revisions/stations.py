"""Station metadata: s3://noaa-ghcn-pds/ghcnd-stations.txt, fixed-width text (NOAA readme section IV).

Verified 2026-12-05: 133,041 lines, all 85 characters, unique IDs, ASCII only. A fixed-width file fails
quietly: one wrong offset shifts every coordinate, so the tests pin real lines (Atlanta, Sydney, Vostok).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .bucket import Bucket

KEY = "ghcnd-stations.txt"
LINE_LENGTH = 85
UNKNOWN_ELEVATION = -999.9

# (name, first column, last column), 1-based and inclusive, exactly as the readme lists them.
COLUMNS = [
    ("station_id", 1, 11),
    ("latitude", 13, 20),
    ("longitude", 22, 30),
    ("elevation_m", 32, 37),
    ("state", 39, 40),
    ("name", 42, 71),
    ("gsn_flag", 73, 75),
    ("hcn_crn_flag", 77, 79),
    ("wmo_id", 81, 85),
]
SCHEMA = pa.schema(
    [
        ("station_id", pa.string()),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("elevation_m", pa.float64()),  # NULL where NOAA writes -999.9 (unknown)
        ("state", pa.string()),
        ("name", pa.string()),
        ("gsn_flag", pa.string()),
        ("hcn_crn_flag", pa.string()),
        ("wmo_id", pa.string()),
    ]
)


class StationsError(Exception):
    pass


@dataclass(frozen=True)
class StationsFile:
    etag: str
    table: pa.Table


def parse(text: str) -> pa.Table:
    rows = {name: [] for name, _, _ in COLUMNS}
    seen = set()
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        # Fields are space-padded to fixed columns. A line cut short (trailing spaces stripped) is padded
        # back; one that is too long, or too short to hold the coordinates, means the layout changed.
        if len(line) > LINE_LENGTH or len(line) < 37:
            raise StationsError(
                f"line {number}: {len(line)} characters, expected up to {LINE_LENGTH}: {line!r}"
            )
        line = line.ljust(LINE_LENGTH)
        fields = {name: line[start - 1 : end].strip() for name, start, end in COLUMNS}
        try:
            latitude, longitude = float(fields["latitude"]), float(fields["longitude"])
            elevation = float(fields["elevation_m"])
        except ValueError as e:
            raise StationsError(f"line {number}: {e}: {line!r}") from e
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            raise StationsError(f"line {number}: coordinates out of range: {line!r}")
        if len(fields["station_id"]) != 11 or fields["station_id"] in seen:
            raise StationsError(f"line {number}: bad or duplicate station id: {line!r}")
        seen.add(fields["station_id"])
        for name in rows:
            value = fields[name]
            if name == "latitude":
                value = latitude
            elif name == "longitude":
                value = longitude
            elif name == "elevation_m":
                value = None if elevation == UNKNOWN_ELEVATION else elevation
            else:
                value = value or None
            rows[name].append(value)
    if not seen:
        raise StationsError("no stations")
    return pa.table(rows, schema=SCHEMA)


def fetch(bucket: Bucket) -> StationsFile:
    """One GET, checked against the listed ETag like every other NOAA file."""
    listed = [o for o in bucket.list(KEY) if o.key == KEY]
    if not listed:
        raise StationsError(f"{KEY} is not in the bucket")
    data = bucket.get(KEY, listed[0].etag)
    return StationsFile(listed[0].etag, parse(data.decode("ascii")))


def write(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    pq.write_table(table, tmp)
    tmp.rename(path)
