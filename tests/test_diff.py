"""G3: every change between two copies of a partition, classified exactly."""

import datetime as dt

import pyarrow.parquet as pq
from conftest import rows, table

from ghcn_revisions import diff
from ghcn_revisions.partitions import Partition

P = Partition(2024, "PRCP")


def write(tmp_path, name, records):
    path = tmp_path / f"{name}.parquet"
    pq.write_table(table(records), path)
    return [path]


def test_each_kind_of_change_is_recorded_once(tmp_path, store):
    old = rows(2024)
    new = [dict(r) for r in old]
    new[5]["DATA_VALUE"] = 999  # a corrected reading
    new[6]["Q_FLAG"] = "X"  # NOAA now flags it: same value, flag-only
    new[7]["OBS_TIME"] = "0900"  # metadata-only
    withdrawn = new.pop(8)  # a reading NOAA withdrew
    new.append(old[0] | {"ID": "CA000000001"})  # a new station-day
    new[9]["M_FLAG"] = ""  # '' and NULL mean the same flag: not a change

    counts = diff.record(store.db, 1, P, write(tmp_path, "old", old), write(tmp_path, "new", new))

    assert counts == diff.Counts(inserts=1, value_updates=1, flag_updates=2, retractions=1)
    changes = store.db.execute(
        """SELECT station_id, obs_date, kind, old_value, new_value, old_q_flag, new_q_flag
             FROM changes ORDER BY kind"""
    ).fetchall()
    assert len(changes) == 5
    retraction = next(c for c in changes if c[2] == "retract")
    assert retraction[:2] == (withdrawn["ID"], dt.date(2024, 1, 9))
    assert retraction[3:5] == (withdrawn["DATA_VALUE"], None)


def test_identical_copies_diff_to_nothing(tmp_path, store):
    old = rows(2024)

    counts = diff.record(
        store.db, 1, P, write(tmp_path, "old", old), write(tmp_path, "new", list(reversed(old)))
    )

    assert counts.total == 0
