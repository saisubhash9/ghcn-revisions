"""What NOAA actually changed between two versions of one partition (G3).

A full outer join on the key (station, date): a key only in the new copy is an insert, a key only in the old
copy is a retraction, and a key in both whose reading, flags or observation time differ is an update. Values
are compared after the same normalization the fingerprint uses (NULL and '' are the same flag), so two copies
with equal fingerprints always diff to nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb

from .partitions import Partition


def _rows(param: str) -> str:
    return f"""SELECT ID, DATE, DATA_VALUE AS v,
                      nullif(M_FLAG, '') AS m, nullif(Q_FLAG, '') AS q,
                      nullif(S_FLAG, '') AS s, nullif(OBS_TIME, '') AS t
                 FROM read_parquet({param})"""


# IS DISTINCT FROM is the null-safe comparison: NULL vs NULL is "not distinct", NULL vs 'X' is distinct.
DIFF = f"""
WITH old AS ({_rows("$old")}), new AS ({_rows("$new")})
SELECT coalesce(n.ID, o.ID)                                   AS station_id,
       strptime(coalesce(n.DATE, o.DATE), '%Y%m%d')::DATE     AS obs_date,
       CASE WHEN o.ID IS NULL THEN 'insert'
            WHEN n.ID IS NULL THEN 'retract'
            ELSE 'update' END                                 AS kind,
       o.v AS old_value, n.v AS new_value,
       o.m AS old_m_flag, n.m AS new_m_flag,
       o.q AS old_q_flag, n.q AS new_q_flag,
       o.s AS old_s_flag, n.s AS new_s_flag,
       o.t AS old_obs_time, n.t AS new_obs_time
  FROM old o FULL OUTER JOIN new n ON o.ID = n.ID AND o.DATE = n.DATE
 WHERE o.ID IS NULL OR n.ID IS NULL
    OR (o.v, o.m, o.q, o.s, o.t) IS DISTINCT FROM (n.v, n.m, n.q, n.s, n.t)
"""


@dataclass(frozen=True)
class Counts:
    inserts: int = 0
    value_updates: int = 0  # the reading changed (its flags may have too)
    flag_updates: int = 0  # same reading; flags or observation time changed
    retractions: int = 0

    @property
    def total(self) -> int:
        return self.inserts + self.value_updates + self.flag_updates + self.retractions


def record(
    db: duckdb.DuckDBPyConnection, version: int, partition: Partition, old: list[Path], new: list[Path]
) -> Counts:
    """Appends every change to the `changes` table under `version` and returns the counts."""
    db.execute(
        f"""INSERT INTO changes
            SELECT $version, $year, $element, d.* FROM ({DIFF}) d""",
        {
            "version": version,
            "year": partition.year,
            "element": partition.element,
            "old": [str(p) for p in old],
            "new": [str(p) for p in new],
        },
    )
    return counts(db, version, partition)


def counts(db: duckdb.DuckDBPyConnection, version: int, partition: Partition) -> Counts:
    row = db.execute(
        """SELECT count(*) FILTER (WHERE kind = 'insert'),
                  count(*) FILTER (WHERE kind = 'update' AND old_value IS DISTINCT FROM new_value),
                  count(*) FILTER (WHERE kind = 'update' AND old_value IS NOT DISTINCT FROM new_value),
                  count(*) FILTER (WHERE kind = 'retract')
             FROM changes WHERE version = ? AND year = ? AND element = ?""",
        [version, partition.year, partition.element],
    ).fetchone()
    return Counts(*row)


def discard(db: duckdb.DuckDBPyConnection, version: int, partition: Partition) -> None:
    db.execute(
        "DELETE FROM changes WHERE version = ? AND year = ? AND element = ?",
        [version, partition.year, partition.element],
    )
