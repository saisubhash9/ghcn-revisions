"""G1: a partition is ingested from exactly one NOAA generation, or not at all.

Each test makes the fake NOAA misbehave the way the real one can during its daily rewrite, and checks that
nothing was kept: no snapshot, no staging leftovers, and the outcome is 'torn' (retry later)."""

import datetime as dt
import uuid

from conftest import ChaosBucket, partition_state, rows, table

from ghcn_revisions.capture import capture, check_partition
from ghcn_revisions.partitions import Partition

NOW = dt.timedelta(0)  # moto's objects are brand new; production waits 10 minutes
P = Partition(2024, "TMAX")


def check(bucket, store, retries=1):
    return check_partition(bucket, store, P, retries=retries, retry_wait=0, settle=NOW, sleep=lambda s: None)


def test_two_generations_listed_at_once(noaa, bucket, store):
    noaa.publish(P, rows(2024))
    noaa.put(
        P, uuid.uuid4().hex, 0, table(rows(2024)[:10])
    )  # NOAA has uploaded one new file, not deleted the old

    result = check(bucket, store)

    assert result.outcome == "torn"
    assert "2 generations listed at once" in result.detail
    assert partition_state(store) == ([], [])


def test_a_part_missing_from_the_listing(noaa, bucket, store):
    generation = noaa.publish(P, rows(2024), files=3)
    noaa.client.delete_object(Bucket="noaa-ghcn-pds", Key=f"{P.prefix}{generation}_1.snappy.parquet")

    result = check(bucket, store)

    assert result.outcome == "torn"
    assert "missing parts [1]" in result.detail
    assert partition_state(store) == ([], [])


def test_file_deleted_between_listing_and_reading(noaa, bucket, store):
    noaa.publish(P, rows(2024))
    # NOAA publishes the next generation (and deletes ours) just before our second read.
    chaos = ChaosBucket(bucket, before_get=lambda n, key: n == 2 and noaa.publish(P, rows(2024)))

    result = check(chaos, store)

    assert result.outcome == "torn"
    assert "was deleted after we listed it" in result.detail
    assert partition_state(store) == ([], [])


def test_file_replaced_between_listing_and_reading(noaa, bucket, store):
    noaa.publish(P, rows(2024))

    def overwrite(n, key):
        if n == 1:  # same key, same size, different bytes: the size check can't notice, If-Match can
            size = noaa.client.head_object(Bucket="noaa-ghcn-pds", Key=key)["ContentLength"]
            noaa.client.put_object(Bucket="noaa-ghcn-pds", Key=key, Body=b"x" * size, ACL="public-read")

    result = check(ChaosBucket(bucket, before_get=overwrite), store)

    assert result.outcome == "torn"
    assert "was replaced after we listed it" in result.detail
    assert partition_state(store) == ([], [])


def test_truncated_download(noaa, bucket, store):
    noaa.publish(P, rows(2024))

    result = check(ChaosBucket(bucket, truncate=True), store)

    assert result.outcome == "torn"
    assert "bytes" in result.detail
    assert partition_state(store) == ([], [])


def test_inventory_changed_while_downloading(noaa, bucket, store):
    generation = noaa.publish(P, rows(2024), files=3)
    # Every read succeeds, but a fourth part appears before we list again.
    late = lambda n, key: n == 3 and noaa.put(P, generation, 3, table(rows(2024)[:5]))  # noqa: E731

    result = check(ChaosBucket(bucket, before_get=late), store)

    assert result.outcome == "torn"
    assert "inventory changed" in result.detail
    assert partition_state(store) == ([], [])


def test_a_retry_after_noaa_finishes_succeeds(noaa, bucket, store):
    noaa.publish(P, rows(2024))
    chaos = ChaosBucket(bucket, before_get=lambda n, key: n == 1 and noaa.publish(P, rows(2024)))

    result = check(chaos, store, retries=2)

    assert result.outcome == "baseline"
    assert result.attempts == 2
    assert len(partition_state(store)[0]) == 1


def test_a_torn_check_is_recorded_without_a_fingerprint(noaa, bucket, store):
    noaa.publish(P, rows(2024))

    capture(
        ChaosBucket(bucket, truncate=True),
        store,
        "run-1",
        [P],
        retries=2,
        retry_wait=0,
        settle=NOW,
        sleep=lambda s: None,
    )

    recorded = store.db.execute("SELECT outcome, attempts, fingerprint FROM checks").fetchall()
    assert recorded == [("torn", 2, None)]


def test_a_generation_still_being_written_is_left_for_later(noaa, bucket, store):
    old = noaa.publish(P, rows(2024))
    # NOAA has deleted the old generation and uploaded parts 0 and 1 of a new 3-part one. One UUID and no
    # gaps, so it looks complete. Only its age gives it away.
    for key in noaa.keys(P):
        noaa.client.delete_object(Bucket="noaa-ghcn-pds", Key=key)
    new = uuid.uuid4().hex
    noaa.put(P, new, 0, table(rows(2024)[:200]))
    noaa.put(P, new, 1, table(rows(2024)[200:400]))
    waits = []

    result = check_partition(
        bucket, store, P, retries=2, retry_wait=1, settle=dt.timedelta(minutes=10), sleep=waits.append
    )

    assert old != new
    assert result.outcome == "torn"
    assert "still settling" in result.detail
    assert waits and waits[0] > 590  # it waited out the rest of the 10 minutes, not the 1-second retry
    assert partition_state(store) == ([], [])
