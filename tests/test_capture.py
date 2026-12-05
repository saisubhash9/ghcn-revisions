"""The capture's classification of each check, what it keeps on disk, and its safety rules."""

import datetime as dt

import pytest
from conftest import partition_state, rows, table

from ghcn_revisions.bucket import S3Bucket
from ghcn_revisions.capture import capture, check_partition, clean_staging
from ghcn_revisions.partitions import Partition
from ghcn_revisions.store import AnotherRunActive, writer_lock

NOW = dt.timedelta(0)  # moto's objects are brand new; production waits 10 minutes
P = Partition(2025, "TMIN")


def check(bucket, store):
    result = check_partition(bucket, store, P, retries=1, retry_wait=0, settle=NOW, sleep=lambda s: None)
    store.record("run", P, result.outcome, result.attempts, result.seconds, **result.fields)
    return result


def test_baseline_then_same_generation_then_renamed_then_changed(noaa, bucket, store):
    records = rows(2025)
    first = noaa.publish(P, records, files=3)
    assert check(bucket, store).outcome == "baseline"

    same = check(bucket, store)
    assert same.outcome == "same_generation"  # every file exactly as before: nothing downloaded
    assert same.fields["rows"] == len(records)  # but the check still reports what the partition holds

    renamed = noaa.publish(P, records, files=5)  # new UUID and file split, identical rows
    assert check(bucket, store).outcome == "renamed"

    corrected = records[:]
    corrected[42] = records[42] | {"DATA_VALUE": -55}
    changed = noaa.publish(P, corrected, files=4)
    assert check(bucket, store).outcome == "changed"

    snapshots, leftovers = partition_state(store)
    kept = {s.split("/")[-1].split("-")[0] for s in snapshots}  # folders are <uuid>-<content digest>
    assert kept == {first, changed}  # the renamed copy was discarded
    assert renamed not in kept
    assert leftovers == []


def test_a_missing_partition(bucket, store):
    assert check(bucket, store).outcome == "missing"


def test_one_failing_partition_does_not_stop_the_run(noaa, bucket, store):
    good = Partition(2025, "TMAX")
    noaa.publish(good, rows(2025))

    class Broken(S3Bucket):
        def list(self, prefix):
            if prefix == P.prefix:
                raise RuntimeError("network down")
            return super().list(prefix)

    checks = capture(
        Broken(client=bucket.client), store, "run-1", [P, good], retries=1, retry_wait=0, settle=NOW
    )

    assert [c.outcome for c in checks] == ["error", "baseline"]
    assert store.db.execute("SELECT count(*) FROM checks WHERE run_id = 'run-1'").fetchone() == (2,)


def test_only_one_writer_at_a_time(tmp_path):
    with writer_lock(tmp_path), pytest.raises(AnotherRunActive), writer_lock(tmp_path):
        pass
    with writer_lock(tmp_path):  # released after the first run ends
        pass


def test_leftovers_of_a_killed_run_are_removed(store):
    (store.staging / ".tmp-2025-TMIN-dead").mkdir(parents=True)

    assert clean_staging(store.staging) == 1
    assert list(store.staging.iterdir()) == []


def test_a_run_killed_after_its_rename_but_before_recording_keeps_the_identical_copy(noaa, bucket, store):
    noaa.publish(P, rows(2025))
    # The previous run verified the generation and renamed it into place, then died before recording.
    check_partition(bucket, store, P, retries=1, retry_wait=0, settle=NOW, sleep=lambda s: None)
    (survivor,) = store.snapshots.glob("2025/TMIN/*")
    (survivor / "from-the-killed-run").touch()

    result = check(bucket, store)

    assert result.outcome == "baseline"
    assert "identical copy" in result.detail
    assert (survivor / "from-the-killed-run").exists()  # the earlier copy was kept, untouched
    assert partition_state(store)[1] == []


def test_new_content_under_the_same_uuid_gets_its_own_folder(noaa, bucket, store):
    generation = noaa.publish(P, rows(2025), files=2)
    check(bucket, store)
    (first,) = store.snapshots.glob("2025/TMIN/*")
    # NOAA rewrites the same keys with other values and keeps the UUID.
    other = rows(2025, value=120)
    noaa.put(P, generation, 0, table(other[:300]))
    noaa.put(P, generation, 1, table(other[300:]))

    result = check(bucket, store)

    assert result.outcome == "changed"
    folders = sorted(store.snapshots.glob("2025/TMIN/*"))
    assert len(folders) == 2 and all(f.name.startswith(generation) for f in folders)
    assert first in folders  # the earlier folder was not renamed or touched


def test_a_file_added_under_the_same_uuid_is_read(noaa, bucket, store):
    records = rows(2025)
    generation = noaa.publish(P, records, files=2)
    check(bucket, store)
    # NOAA adds a part without a new UUID: the UUID alone would say "same generation".
    new_station = [r | {"ID": "CA" + r["ID"][2:]} for r in rows(2025, stations=1, days=5)]
    noaa.put(P, generation, 2, table(new_station))

    result = check(bucket, store)

    assert result.outcome == "changed"


def test_an_empty_listing_for_a_partition_seen_before_is_retried_not_missing(noaa, bucket, store):
    generation = noaa.publish(P, rows(2025))
    check(bucket, store)
    for key in noaa.keys(P):  # NOAA has deleted the old generation and not yet uploaded the new one
        noaa.client.delete_object(Bucket="noaa-ghcn-pds", Key=key)

    result = check(bucket, store)

    assert result.outcome == "torn"
    assert "existed before" in result.detail
    assert generation  # the earlier snapshot is untouched
    assert len(partition_state(store)[0]) == 1


def test_an_older_fingerprint_algorithm_starts_a_new_baseline(noaa, bucket, store):
    generation = noaa.publish(P, rows(2025))
    store.record("old-run", P, "baseline", 1, 0.0, uuid="old", fingerprint="md5sum-v1:600:1:2", inventory="x")

    result = check(bucket, store)

    assert result.outcome == "baseline"  # not 'changed': v1 and v2 fingerprints can't be compared
    assert result.fields["uuid"] == generation
