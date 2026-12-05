"""One check of one partition, and the daily capture over all of them.

Outcomes, recorded per partition per run:
  baseline         first verified copy of this partition (kept)
  same_generation  NOAA hasn't republished since our last good check (nothing downloaded)
  renamed          new generation, identical rows: a no-op (the copy is discarded, G2)
  changed          new generation, different rows: kept for phase 2's diff
  torn             NOAA was mid-rewrite on every attempt (nothing written, G1)
  missing          no such partition
  rejected         breaks the data contract (nothing kept)
  error            anything unexpected
"""

from __future__ import annotations

import datetime as dt
import shutil
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import duckdb

from .bucket import Bucket
from .contract import ContractError, check_rows, check_schema
from .fingerprint import ALGORITHM, algorithm, fingerprint
from .generation import PartitionMissing, TornRead, UnexpectedLayout, download, files_in, pin, promote
from .partitions import Partition
from .store import Store


@dataclass
class Check:
    partition: Partition
    outcome: str
    attempts: int = 1
    seconds: float = 0.0
    fields: dict = field(default_factory=dict)

    @property
    def detail(self) -> str | None:
        return self.fields.get("detail")


def check_partition(
    bucket: Bucket,
    store: Store,
    partition: Partition,
    retries: int = 3,
    retry_wait: float = 60.0,
    settle: dt.timedelta = dt.timedelta(minutes=10),
    sleep: Callable[[float], None] = time.sleep,
) -> Check:
    started = time.monotonic()
    previous = store.last_good(partition)
    for attempt in range(1, retries + 1):
        try:
            check = _attempt(bucket, store, partition, previous, settle)
            check.attempts = attempt
            break
        except TornRead as e:
            if attempt == retries:
                check = Check(partition, "torn", attempt, fields={"detail": str(e)})
                break
            # NOAA's rewrite of a partition takes seconds to minutes. A generation that is still settling
            # says exactly how long is left, so wait that long rather than a guess.
            sleep(max(retry_wait * attempt, e.retry_after or 0))
        except PartitionMissing:
            check = Check(partition, "missing", attempt)
            break
        except (ContractError, UnexpectedLayout) as e:
            check = Check(partition, "rejected", attempt, fields={"detail": str(e)})
            break
    check.seconds = round(time.monotonic() - started, 3)
    return check


def _attempt(bucket: Bucket, store: Store, partition: Partition, previous, settle: dt.timedelta) -> Check:
    try:
        generation = pin(bucket, partition, settle)
    except PartitionMissing:
        if previous:  # it existed before, so an empty listing is NOAA between deleting and uploading
            raise TornRead(f"{partition}: no files listed, but the partition existed before") from None
        raise
    meta = {
        "uuid": generation.uuid,
        "files": len(generation.objects),
        "bytes": generation.bytes,
        "newest_modified": max(o.last_modified for o in generation.objects),
        "inventory": generation.inventory_digest(),
    }
    # Nothing to download only if every file is exactly as before: same UUID, names, ETags and sizes.
    if previous and previous.uuid == generation.uuid and previous.inventory == meta["inventory"]:
        return Check(partition, "same_generation", fields={**meta, **previous.report()})

    tmp = download(bucket, generation, store.staging)
    try:
        files = files_in(tmp)
        check_schema(files)
        with duckdb.connect() as con:
            report = check_rows(con, files, partition)
            fp = fingerprint(con, files)
        meta |= {
            "rows": report.rows,
            "stations": report.stations,
            "last_date": report.last_date,
            "failed_qc": report.failed_qc,
            "fingerprint": fp,
        }
        # A fingerprint from an older algorithm can't be compared: this check becomes the new baseline.
        comparable = previous is not None and algorithm(previous.fingerprint) == ALGORITHM
        if comparable and previous.fingerprint == fp:
            shutil.rmtree(tmp)
            outcome = "same_generation" if previous.uuid == generation.uuid else "renamed"
            return Check(partition, outcome, fields=meta)
        note = _publish(tmp, store.snapshot_dir(partition, generation.uuid), fp)
        if note:
            meta["detail"] = note
        return Check(partition, "changed" if comparable else "baseline", fields=meta)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def _publish(tmp: Path, destination: Path, fp: str) -> str | None:
    """Puts the verified copy in place. A copy can already be there: a run killed after its rename but
    before recording the check, or a UUID NOAA reused. Keep it only if its rows match; otherwise move it
    aside (never delete evidence) and put the verified copy in its place."""
    if destination.exists():
        try:
            with duckdb.connect() as con:
                existing = fingerprint(con, files_in(destination)) if files_in(destination) else None
        except duckdb.Error:
            existing = None
        if existing == fp:
            shutil.rmtree(tmp)
            return "kept the identical copy left by an interrupted run"
        aside = destination.with_name(
            f"{destination.name}.superseded-{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%S}"
        )
        destination.rename(aside)
        promote(tmp, destination)
        return f"a different copy under this UUID was moved to {aside.name}"
    promote(tmp, destination)
    return None


def capture(bucket: Bucket, store: Store, run_id: str, partitions: list[Partition], **options) -> list[Check]:
    checks = []
    for partition in partitions:
        try:
            check = check_partition(bucket, store, partition, **options)
        except Exception as e:  # one bad partition never stops the run
            check = Check(partition, "error", fields={"detail": f"{type(e).__name__}: {e}"})
        store.record(run_id, partition, check.outcome, check.attempts, check.seconds, **check.fields)
        checks.append(check)
    return checks


def clean_staging(staging: Path) -> int:
    """Leftovers of a killed run are unverified by definition: remove them before starting."""
    removed = 0
    if staging.exists():
        for leftover in staging.glob(".tmp-*"):
            shutil.rmtree(leftover, ignore_errors=True)
            removed += 1
    return removed
