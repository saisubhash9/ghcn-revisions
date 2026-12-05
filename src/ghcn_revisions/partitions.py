"""What we ingest: one partition is one year of one element in NOAA's Parquet layout.

NOAA publishes s3://noaa-ghcn-pds/parquet/by_year/YEAR=<year>/ELEMENT=<element>/<uuid>_<n>.snappy.parquet
and rewrites every partition daily under a new UUID. The year and element exist only in this path,
not as columns in the files, so they travel with the partition and are added to every row we load.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

BUCKET = "noaa-ghcn-pds"
PARQUET_PREFIX = "parquet/by_year"

# Daily max and min temperature (tenths of °C) and precipitation (tenths of mm).
ELEMENTS = ("TMAX", "TMIN", "PRCP")
FIRST_YEAR = 2016
EARLIEST_RECORD_YEAR = 1750  # the oldest year in the archive


@dataclass(frozen=True, order=True)
class Partition:
    year: int
    element: str

    @property
    def prefix(self) -> str:
        """The S3 key prefix that holds this partition's files. The trailing slash matters:
        without it, YEAR=2016/ELEMENT=TMAX would also match ELEMENT=TMAXN if NOAA ever added one."""
        return f"{PARQUET_PREFIX}/YEAR={self.year}/ELEMENT={self.element}/"

    def __str__(self) -> str:
        return f"{self.year}/{self.element}"


def parse_years(spec: str, today: dt.date | None = None) -> list[int]:
    """'2016-2026', '2024' or '2016,2020,2024' to a sorted list of distinct years."""
    current = (today or dt.date.today()).year
    years: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"empty year in {spec!r}")
        if "-" in part:
            start, end = (int(x) for x in part.split("-", 1))
            if start > end:
                raise ValueError(f"year range {part!r} runs backwards")
            years.update(range(start, end + 1))
        else:
            years.add(int(part))
    out_of_range = [y for y in years if not EARLIEST_RECORD_YEAR <= y <= current]
    if out_of_range:
        raise ValueError(f"years outside {EARLIEST_RECORD_YEAR}-{current}: {sorted(out_of_range)}")
    return sorted(years)


def parse_elements(spec: str) -> list[str]:
    elements = [e.strip().upper() for e in spec.split(",") if e.strip()]
    unknown = [e for e in elements if e not in ELEMENTS]
    if unknown or not elements:
        raise ValueError(f"elements must be among {', '.join(ELEMENTS)}, got {spec!r}")
    return list(dict.fromkeys(elements))


def partitions(years: list[int], elements: list[str]) -> list[Partition]:
    return sorted(Partition(y, e) for y in years for e in elements)
