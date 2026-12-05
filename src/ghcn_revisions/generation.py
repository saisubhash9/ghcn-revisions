"""Pin one NOAA generation of a partition and copy it locally, or fail without writing anything (G1).

NOAA rewrites every partition daily: it uploads <new-uuid>_0..n and deletes the old UUID's files. An S3
listing is not a snapshot, so a listing taken mid-rewrite can mix generations, and a file can vanish or be
replaced between our listing and our read. Every one of those cases raises TornRead, and the caller tries
again later. The local copy only becomes visible after the whole generation is verified.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import re
import shutil
import uuid as uuidlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from .bucket import Bucket, ObjectChanged, ObjectInfo, ObjectMissing
from .partitions import Partition

FILE_NAME = re.compile(r"^(?P<uuid>[0-9a-f]{32})_(?P<part>\d+)\.snappy\.parquet$")


class TornRead(Exception):
    """The partition changed under us. Retryable: NOAA is mid-rewrite. `retry_after`, when known, is how
    long to wait before the same check can succeed."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class PartitionMissing(Exception):
    """No objects under the partition's prefix."""


class UnexpectedLayout(Exception):
    """An object name we don't recognize. Not retryable: the layout changed and the code must too."""


@dataclass(frozen=True)
class Generation:
    partition: Partition
    uuid: str
    objects: tuple[ObjectInfo, ...]  # in part-number order

    @property
    def bytes(self) -> int:
        return sum(o.size for o in self.objects)

    def inventory(self) -> set[tuple[str, str, int]]:
        return {(o.key, o.etag, o.size) for o in self.objects}

    def inventory_digest(self) -> str:
        """Names, ETags and sizes of every file. Same UUID but a different digest means NOAA added or
        rewrote a file without a new UUID, so the stored copy can't be trusted to still match."""
        lines = sorted(f"{key} {etag} {size}" for key, etag, size in self.inventory())
        return hashlib.md5("\n".join(lines).encode()).hexdigest()


def pin(
    bucket: Bucket,
    partition: Partition,
    settle: dt.timedelta = dt.timedelta(0),
    now: dt.datetime | None = None,
) -> Generation:
    """Lists the partition and requires one complete generation: one UUID, parts 0..n-1 with no gaps, and
    no file newer than `settle`. The last rule covers an upload still in progress after NOAA deleted the old
    generation: parts 0..k of the new one would otherwise look complete."""
    objects = bucket.list(partition.prefix)
    if not objects:
        raise PartitionMissing(str(partition))
    parsed = []
    for o in objects:
        name = o.key[len(partition.prefix) :]
        match = FILE_NAME.match(name)
        if not match:
            raise UnexpectedLayout(f"unexpected object {o.key}")
        parsed.append((match["uuid"], int(match["part"]), o))
    uuids = sorted({u for u, _, _ in parsed})
    if len(uuids) > 1:
        raise TornRead(
            f"{partition}: {len(uuids)} generations listed at once ({', '.join(u[:8] for u in uuids)})"
        )
    parts = sorted(p for _, p, _ in parsed)
    if parts != list(range(len(parts))):
        missing = sorted(set(range(max(parts) + 1)) - set(parts))
        raise TornRead(f"{partition}: generation {uuids[0][:8]} is missing parts {missing}")
    ordered = tuple(o for _, _, o in sorted(parsed, key=lambda t: t[1]))
    age = (now or dt.datetime.now(dt.UTC)) - max(o.last_modified for o in ordered)
    if age < settle:
        raise TornRead(
            f"{partition}: generation {uuids[0][:8]} is still settling ({age.total_seconds():.0f} s old)",
            retry_after=(settle - age).total_seconds(),
        )
    return Generation(partition, uuids[0], ordered)


def download(bucket: Bucket, generation: Generation, staging: Path, workers: int = 8) -> Path:
    """Copies every file of the pinned generation into a fresh temporary directory under `staging`, then
    lists the partition again: the inventory must be exactly what we pinned. Returns the temporary
    directory. On any failure the directory is removed, so nothing partial is ever left behind."""
    staging.mkdir(parents=True, exist_ok=True)
    tmp = (
        staging / f".tmp-{generation.partition.year}-{generation.partition.element}-{uuidlib.uuid4().hex[:8]}"
    )
    tmp.mkdir()
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            fetched = pool.map(lambda o: _fetch(bucket, o), generation.objects)
            for obj, data in zip(generation.objects, fetched, strict=True):
                (tmp / obj.key.rsplit("/", 1)[1]).write_bytes(data)
        relisted = {(o.key, o.etag, o.size) for o in bucket.list(generation.partition.prefix)}
        if relisted != generation.inventory():
            raise TornRead(f"{generation.partition}: the inventory changed while we were downloading")
        return tmp
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise


def _fetch(bucket: Bucket, obj: ObjectInfo) -> bytes:
    try:
        data = bucket.get(obj.key, obj.etag)
    except ObjectChanged as e:
        raise TornRead(f"{obj.key} was replaced after we listed it") from e
    except ObjectMissing as e:
        raise TornRead(f"{obj.key} was deleted after we listed it") from e
    if len(data) != obj.size:
        raise TornRead(f"{obj.key}: got {len(data)} of {obj.size} bytes")
    return data


def files_in(directory: Path) -> list[Path]:
    return sorted(directory.glob("*.snappy.parquet"), key=lambda p: int(FILE_NAME.match(p.name)["part"]))


def promote(tmp: Path, destination: Path) -> Path:
    """Makes a verified copy visible with one atomic rename on the same filesystem. The destination must
    not exist: the caller decides what to do with an existing copy."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp.rename(destination)
    return destination
