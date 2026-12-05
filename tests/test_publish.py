"""G3 and G4 end to end: capture from a fake NOAA, publish with the real dbt project, then misbehave."""

import datetime as dt

import duckdb
import pytest
from conftest import put_stations, rows, stations_for, table

from ghcn_revisions import published
from ghcn_revisions.capture import capture
from ghcn_revisions.partitions import Partition
from ghcn_revisions.publish import PublishBlocked, publish

NOW = dt.timedelta(0)  # moto's objects are brand new; production waits 10 minutes
TMAX, PRCP = Partition(2024, "TMAX"), Partition(2024, "PRCP")


class Crash(Exception):
    pass


def crash_at(point):
    def fault(where):
        if where == point:
            raise Crash(where)

    return fault


@pytest.fixture
def world(noaa, bucket, store):
    """Two partitions on the fake NOAA, their stations listed, captured and published once (v1)."""
    tmax, prcp = rows(2024, value=150), rows(2024, value=30)
    noaa.publish(TMAX, tmax)
    noaa.publish(PRCP, prcp)
    put_stations(noaa.client, stations_for(tmax))
    run(bucket, store)
    first = publish(bucket, store, store.root)
    return {"tmax": tmax, "first": first}


def run(bucket, store, parts=(TMAX, PRCP)):
    return capture(bucket, store, "run", list(parts), retries=1, retry_wait=0, settle=NOW)


def corrected(records):
    new = [dict(r) for r in records]
    new[5]["DATA_VALUE"] = 251  # 25.1 °C: a plausible correction
    new[6]["Q_FLAG"] = "X"
    new[7]["OBS_TIME"] = "0900"
    del new[8]
    new.append(records[0] | {"ID": "CA000000001"})
    return new


def marts_count(store, sql):
    manifest = published.current(store.root)
    with duckdb.connect(str(manifest.marts(store.root)), read_only=True) as db:
        return db.execute(sql).fetchone()[0]


def test_the_first_publish_is_a_baseline_readers_can_query(world, store):
    first = world["first"]

    assert first.version == 1
    assert sorted(p.kind for p in first.partitions) == ["baseline", "baseline"]
    assert published.current_version(store.root) == 1
    assert store.db.execute("SELECT count(*) FROM changes").fetchone() == (0,)  # a baseline audits no rows
    assert marts_count(store, "SELECT count(*) FROM obs_clean") == 2 * len(world["tmax"])
    assert marts_count(store, "SELECT count(*) FROM stations_observed WHERE name IS NOT NULL") == 20
    assert marts_count(store, "SELECT round(max(tmax_c), 1) FROM station_daily") == 16.9  # tenths became °C


def test_publishing_again_with_nothing_new_is_a_no_op(world, bucket, store):
    assert publish(bucket, store, store.root).version is None
    assert store.db.execute("SELECT count(*) FROM versions").fetchone() == (1,)


def test_a_renamed_generation_publishes_nothing(world, noaa, bucket, store):
    noaa.publish(TMAX, world["tmax"], files=5)  # new UUID and split, identical rows
    assert {c.outcome for c in run(bucket, store)} == {"renamed", "same_generation"}

    assert publish(bucket, store, store.root).version is None


def test_corrections_and_retractions_are_audited_exactly(world, noaa, bucket, store):
    before = published.current(store.root)
    noaa.publish(TMAX, corrected(world["tmax"]))
    run(bucket, store)

    result = publish(bucket, store, store.root)

    assert result.version == 2
    (changed,) = result.partitions
    c = changed.counts
    assert (changed.kind, c.inserts, c.value_updates, c.flag_updates, c.retractions) == (
        "changed",
        1,
        1,
        2,
        1,
    )
    kinds = store.db.execute(
        "SELECT kind, count(*) FROM changes WHERE version = 2 GROUP BY 1 ORDER BY 1"
    ).fetchall()
    assert kinds == [("insert", 1), ("retract", 1), ("update", 3)]
    after = published.current(store.root)
    assert after.partitions["2024/TMAX"].uuid != before.partitions["2024/TMAX"].uuid
    assert after.partitions["2024/PRCP"] == before.partitions["2024/PRCP"]  # untouched partitions carry over


def test_a_suspiciously_large_retraction_is_held_back(world, noaa, bucket, store):
    noaa.publish(
        TMAX, world["tmax"][:300]
    )  # half the rows gone: more like a partial publish than a correction
    run(bucket, store)

    held = publish(bucket, store, store.root)

    assert held.version is None
    assert held.partitions[0].kind == "held"
    assert published.current_version(store.root) == 1
    assert store.db.execute("SELECT kind FROM publishes WHERE kind = 'held'").fetchall() == [("held",)]

    allowed = publish(bucket, store, store.root, allow_large_retractions=True)

    assert allowed.version is not None
    assert allowed.partitions[0].counts.retractions == 300


def test_a_crash_before_the_swap_leaves_readers_on_the_old_version(world, noaa, bucket, store):
    noaa.publish(TMAX, corrected(world["tmax"]))
    run(bucket, store)

    with pytest.raises(Crash):
        publish(bucket, store, store.root, fault=crash_at("after_marts"))

    assert published.current_version(store.root) == 1  # readers never saw the half-done version
    assert marts_count(store, "SELECT count(*) FROM obs_clean") == 2 * len(world["tmax"])

    result = publish(bucket, store, store.root)  # recovery rolls the pending version back, then republishes

    assert result.recovered == ["v2: interrupted before the swap, rolled back"]
    assert result.version == 3
    assert store.db.execute("SELECT count(*) FROM changes").fetchone() == (5,)  # audited once, not twice


def test_a_crash_after_the_swap_is_recorded_as_published(world, noaa, bucket, store):
    noaa.publish(TMAX, corrected(world["tmax"]))
    run(bucket, store)

    with pytest.raises(Crash):
        publish(bucket, store, store.root, fault=crash_at("after_swap"))

    assert published.current_version(store.root) == 2
    result = publish(bucket, store, store.root)

    assert result.recovered == ["v2: CURRENT already named it, marked published"]
    assert result.version is None  # nothing left to do
    statuses = store.db.execute("SELECT version, status FROM versions ORDER BY version").fetchall()
    assert statuses == [(1, "published"), (2, "published")]


def test_a_failing_data_test_blocks_the_version(world, noaa, bucket, store):
    bad = [dict(r) for r in world["tmax"]]
    bad[3]["DATA_VALUE"] = 9999  # 999.9 °C with a blank quality flag: a unit bug, not weather
    noaa.publish(TMAX, bad)
    run(bucket, store)

    with pytest.raises(PublishBlocked) as blocked:
        publish(bucket, store, store.root)

    assert any("clean_values_are_physically_possible" in f for f in blocked.value.failures)
    assert published.current_version(store.root) == 1
    assert store.db.execute("SELECT status FROM versions WHERE version = 2").fetchone() == ("rolled_back",)
    assert store.db.execute("SELECT count(*) FROM changes WHERE version = 2").fetchone() == (0,)


def test_a_new_station_list_alone_makes_a_version_and_old_marts_are_pruned(world, noaa, bucket, store):
    for extra in range(4):
        put_stations(noaa.client, stations_for(world["tmax"]) + [f"CA00000000{extra}"])
        assert publish(bucket, store, store.root).stations_changed

    kept = sorted(p.name for p in (store.root / "published" / "versions").iterdir())
    assert kept == ["v000003", "v000004", "v000005"]
    assert published.manifest_path(store.root, 1).exists()  # manifests are history and stay


def test_a_broken_station_list_does_not_block_new_observations(world, noaa, bucket, store):
    noaa.client.put_object(
        Bucket="noaa-ghcn-pds", Key="ghcnd-stations.txt", Body=b"garbage", ACL="public-read"
    )
    noaa.publish(TMAX, corrected(world["tmax"]))
    run(bucket, store)

    result = publish(bucket, store, store.root)

    assert result.version == 2  # the corrections went live
    assert any("station list not updated" in w for w in result.warnings)
    assert published.current(store.root).stations == published.load(store.root, 1).stations


def test_a_same_uuid_rewrite_never_touches_the_files_a_published_version_reads(world, noaa, bucket, store):
    live = published.current(store.root)
    files = [store.root / f for f in live.partitions["2024/TMAX"].files]
    before = [f.read_bytes() for f in files]
    uuid = live.partitions["2024/TMAX"].uuid
    for key in noaa.keys(TMAX):  # NOAA rewrites the same keys with corrected rows, keeping the UUID
        noaa.client.delete_object(Bucket="noaa-ghcn-pds", Key=key)
    fixed = corrected(world["tmax"])
    noaa.put(TMAX, uuid, 0, table(fixed))
    run(bucket, store)

    assert [f.read_bytes() for f in files] == before  # v1's readers are unaffected
    result = publish(bucket, store, store.root)

    assert result.partitions[0].counts.total == 5  # and the diff sees the real changes, not zero
    assert published.current(store.root).partitions["2024/TMAX"].files != live.partitions["2024/TMAX"].files


def test_the_report_leaves_out_what_was_held_back(world, noaa, bucket, store, capsys):
    from ghcn_revisions.cli import main

    noaa.publish(TMAX, world["tmax"][:300])  # held: half the rows gone
    prcp = rows(2024, value=30)
    prcp[0]["DATA_VALUE"] = 31  # one real correction, published
    noaa.publish(PRCP, prcp)
    put_stations(noaa.client, stations_for(world["tmax"]))
    run(bucket, store)
    result = publish(bucket, store, store.root)
    assert sorted(p.kind for p in result.partitions) == ["changed", "held"]
    store.close()

    main(["changes", "--data-dir", str(store.root)])
    out = capsys.readouterr().out

    line = next(line for line in out.splitlines() if line.startswith("v000002"))
    assert line.split()[-2:] == ["0", "1"]  # 0 retracted (the held 300 are not counted), 1 held
    assert "2024/TMAX  300 retractions" in out
    store.db = duckdb.connect(str(store.root / "state.duckdb"))  # let the fixture close it again
