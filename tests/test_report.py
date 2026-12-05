"""The revision report counts what NOAA did each night, from the checks and the audit of what went live."""

import pytest
from conftest import put_stations, rows, stations_for
from test_publish import PRCP, TMAX, Crash, corrected, crash_at

from ghcn_revisions import published
from ghcn_revisions.capture import capture
from ghcn_revisions.publish import publish
from ghcn_revisions.report import revisions
from ghcn_revisions.store import GOOD_OUTCOMES

NOW = {"retries": 1, "retry_wait": 0, "settle": __import__("datetime").timedelta(0)}


def night(bucket, store, run_id, at):
    """One capture of both partitions, recorded as if it ran at `at` (UTC), so nights are deterministic."""
    store.start_run(run_id, "test")
    capture(bucket, store, run_id, [TMAX, PRCP], **NOW)
    store.db.execute("UPDATE checks SET checked_at = ?::TIMESTAMPTZ WHERE run_id = ?", [at, run_id])


@pytest.fixture
def three_nights(noaa, bucket, store):
    tmax = rows(2024, value=150)
    noaa.publish(TMAX, tmax)
    noaa.publish(PRCP, rows(2024, value=30))
    put_stations(noaa.client, stations_for(tmax))
    night(bucket, store, "a", "2026-12-01 03:00:00+00")  # first capture: baselines
    assert publish(bucket, store, store.root).version == 1
    noaa.publish(TMAX, tmax, files=5)  # NOAA rewrites TMAX with identical rows
    night(bucket, store, "b", "2026-12-02 03:00:00+00")
    noaa.publish(TMAX, corrected(tmax))  # NOAA corrects TMAX
    night(bucket, store, "c1", "2026-12-03 03:00:00+00")
    return tmax


def test_each_night_counts_once_per_partition_by_what_noaa_did(three_nights, bucket, store):
    assert publish(bucket, store, store.root).version == 2
    night(bucket, store, "c2", "2026-12-03 03:30:00+00")  # a second run that night sees nothing new

    r = revisions(store.db, published.current_version(store.root))

    assert [
        (str(n["night"]), n["baseline"], n["not_republished"], n["renamed"], n["changed"])
        for n in r["per_night"]
    ] == [
        ("2026-12-01", 2, 0, 0, 0),
        ("2026-12-02", 0, 1, 1, 0),
        ("2026-12-03", 0, 1, 0, 1),  # the later same_generation check does not hide the change
    ]
    assert (r["nights"], r["republished"], r["changed"], r["renamed"], r["published_versions"]) == (
        3,
        2,
        1,
        1,
        2,
    )
    assert r["audit"] == {
        "inserts": 1,
        "value_corrections": 1,
        "flag_only_changes": 2,
        "withdrawals": 1,
        "in_past_years": 5,  # 2024 readings, changed by a version published in 2026
        "stations": 2,
    }
    assert set(GOOD_OUTCOMES) >= {"baseline", "renamed", "changed", "same_generation"}


def test_a_version_live_but_not_yet_recorded_still_counts(three_nights, bucket, store):
    with pytest.raises(Crash):
        publish(bucket, store, store.root, fault=crash_at("after_swap"))  # live, still 'pending' in the db

    assert revisions(store.db, published.current_version(store.root))["audit"]["value_corrections"] == 1
    assert (
        revisions(store.db, None)["audit"]["value_corrections"] == 0
    )  # without the live version: not counted
