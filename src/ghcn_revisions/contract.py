"""The data contract (G5): what a NOAA partition must look like before we accept it.

Frozen from the live data and NOAA's readme (https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt),
2026-12-05. A violation rejects the whole partition: silently fixing a bad publish would hide it.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from .partitions import Partition

# Year and element are not columns: they live only in the S3 path.
SCHEMA = {
    "ID": "string",
    "DATE": "string",  # YYYYMMDD, the station's local calendar day
    "DATA_VALUE": "int64",  # tenths of °C (TMAX, TMIN) or tenths of mm (PRCP)
    "M_FLAG": "string",
    "Q_FLAG": "string",  # blank means the value PASSED NOAA's quality checks
    "S_FLAG": "string",
    "OBS_TIME": "string",
}
MEASUREMENT_FLAGS = set("ABCDEFGHIKLOPTW")  # 'T' with value 0 is trace precipitation, not missing
QUALITY_FLAGS = set("DGIKLMNORSTWXZ")
LEGACY_MISSING = -9999  # the old text format's missing marker; reported if it ever appears


class ContractError(Exception):
    """The partition breaks the contract. Not retryable."""


@dataclass(frozen=True)
class Report:
    files: int
    rows: int
    stations: int
    first_date: dt.date
    last_date: dt.date
    failed_qc: int  # rows NOAA flagged (non-blank Q_FLAG); kept in the raw data
    trace: int  # M_FLAG 'T'
    legacy_missing: int
    unknown_source_flags: int

    def as_dict(self) -> dict:
        d = asdict(self)
        d["first_date"], d["last_date"] = self.first_date.isoformat(), self.last_date.isoformat()
        return d


def check_schema(files: list[Path]) -> None:
    """Every file must be readable Parquet with exactly the expected columns and types."""
    if not files:
        raise ContractError("no files")
    for f in files:
        try:
            schema = pq.read_schema(f)
        except Exception as e:  # pyarrow raises several types for a corrupt footer
            raise ContractError(f"{f.name} is not readable Parquet: {e}") from e
        found = {field.name: str(field.type) for field in schema}
        if found != SCHEMA:
            raise ContractError(f"{f.name}: schema {found} differs from the contract {SCHEMA}")


def check_rows(con: duckdb.DuckDBPyConnection, files: list[Path], partition: Partition) -> Report:
    paths = [str(f) for f in files]
    row = con.execute(
        """
        SELECT count(*),
               count(DISTINCT ID),
               min(DATE), max(DATE),
               count(*) - count(DISTINCT (ID, DATE))                                   AS duplicate_keys,
               count(*) FILTER (WHERE ID IS NULL OR DATE IS NULL OR DATA_VALUE IS NULL) AS null_required,
               count(*) FILTER (WHERE try_strptime(DATE, '%Y%m%d') IS NULL
                                   OR substr(DATE, 1, 4) <> ?)                         AS bad_dates,
               count(*) FILTER (WHERE nullif(trim(M_FLAG), '') IS NOT NULL
                                  AND M_FLAG NOT IN (SELECT unnest(?::VARCHAR[])))     AS unknown_m,
               count(*) FILTER (WHERE nullif(trim(Q_FLAG), '') IS NOT NULL
                                  AND Q_FLAG NOT IN (SELECT unnest(?::VARCHAR[])))     AS unknown_q,
               count(*) FILTER (WHERE nullif(trim(Q_FLAG), '') IS NOT NULL)            AS failed_qc,
               count(*) FILTER (WHERE M_FLAG = 'T')                                    AS trace,
               count(*) FILTER (WHERE DATA_VALUE = ?)                                  AS legacy_missing,
               count(*) FILTER (WHERE S_FLAG IS NULL OR length(S_FLAG) <> 1)           AS unknown_s
          FROM read_parquet(?)
        """,
        [str(partition.year), sorted(MEASUREMENT_FLAGS), sorted(QUALITY_FLAGS), LEGACY_MISSING, paths],
    ).fetchone()
    (rows, stations, first, last, duplicates, nulls, bad_dates, unknown_m, unknown_q,
     failed_qc, trace, legacy, unknown_s) = row  # fmt: skip
    problems = []
    if rows == 0:
        problems.append("no rows")
    if duplicates:
        problems.append(f"{duplicates} duplicate (ID, DATE) keys")
    if nulls:
        problems.append(f"{nulls} rows missing ID, DATE or DATA_VALUE")
    if bad_dates:
        problems.append(f"{bad_dates} dates that are not YYYYMMDD in {partition.year}")
    if unknown_m:
        problems.append(f"{unknown_m} unknown measurement flags")
    if unknown_q:
        problems.append(f"{unknown_q} unknown quality flags")
    if problems:
        raise ContractError(f"{partition}: " + "; ".join(problems))
    return Report(
        files=len(files),
        rows=rows,
        stations=stations,
        first_date=dt.datetime.strptime(first, "%Y%m%d").date(),
        last_date=dt.datetime.strptime(last, "%Y%m%d").date(),
        failed_qc=failed_qc,
        trace=trace,
        legacy_missing=legacy,
        unknown_source_flags=unknown_s,
    )
