"""A fake NOAA: an in-memory S3 (moto) plus a publisher that writes generations the way NOAA does,
<uuid>_<n>.snappy.parquet files and then the old generation deleted."""

from __future__ import annotations

import io
import threading
import uuid as uuidlib
from collections.abc import Callable

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from ghcn_revisions.bucket import ObjectInfo, S3Bucket
from ghcn_revisions.partitions import BUCKET, Partition
from ghcn_revisions.store import Store

SCHEMA = pa.schema(
    [
        ("ID", pa.string()),
        ("DATE", pa.string()),
        ("DATA_VALUE", pa.int64()),
        ("M_FLAG", pa.string()),
        ("Q_FLAG", pa.string()),
        ("S_FLAG", pa.string()),
        ("OBS_TIME", pa.string()),
    ]
)


def rows(year: int, stations: int = 20, days: int = 30, value: int = 150) -> list[dict]:
    """stations × days rows of a plausible partition, no duplicate (ID, DATE) keys."""
    out = []
    for s in range(stations):
        for d in range(days):
            month, day = divmod(d, 28)
            out.append(
                {
                    "ID": f"USW000{s:05d}",
                    "DATE": f"{year}{month + 1:02d}{day + 1:02d}",
                    "DATA_VALUE": value + s,
                    "M_FLAG": None,
                    "Q_FLAG": None,
                    "S_FLAG": "7",
                    "OBS_TIME": "0700",
                }
            )
    return out


def table(records: list[dict], schema: pa.Schema = SCHEMA) -> pa.Table:
    return pa.Table.from_pylist(records, schema=schema)


def parquet_bytes(t: pa.Table) -> bytes:
    sink = io.BytesIO()
    pq.write_table(t, sink, compression="snappy")
    return sink.getvalue()


class FakeNoaa:
    def __init__(self, client):
        self.client = client

    def keys(self, partition: Partition) -> list[str]:
        listed = self.client.list_objects_v2(Bucket=BUCKET, Prefix=partition.prefix)
        return [o["Key"] for o in listed.get("Contents", [])]

    def put(self, partition: Partition, uuid: str, part: int, t: pa.Table) -> str:
        key = f"{partition.prefix}{uuid}_{part}.snappy.parquet"
        # Public read, like NOAA's bucket: the pipeline reads anonymously.
        self.client.put_object(Bucket=BUCKET, Key=key, Body=parquet_bytes(t), ACL="public-read")
        return key

    def publish(
        self,
        partition: Partition,
        records: list[dict],
        files: int = 3,
        keep_old: bool = False,
        schema: pa.Schema = SCHEMA,
    ) -> str:
        """Uploads a new generation split across `files` files, then deletes the previous one."""
        old = self.keys(partition)
        uuid = uuidlib.uuid4().hex
        t = table(records, schema)
        size = -(-t.num_rows // files)
        for part in range(files):
            self.put(partition, uuid, part, t.slice(part * size, size))
        if not keep_old:
            for key in old:
                self.client.delete_object(Bucket=BUCKET, Key=key)
        return uuid


class ChaosBucket:
    """Wraps the real bucket client and lets a test act at the worst moment: just before a read."""

    def __init__(
        self, inner: S3Bucket, before_get: Callable[[int, str], None] | None = None, truncate: bool = False
    ):
        self.inner, self.before_get, self.truncate, self.gets = inner, before_get, truncate, 0
        self._lock = threading.Lock()  # downloads run in parallel threads

    def list(self, prefix: str) -> list[ObjectInfo]:
        return self.inner.list(prefix)

    def get(self, key: str, etag: str) -> bytes:
        with self._lock:
            self.gets += 1
            if self.before_get:
                self.before_get(self.gets, key)
        data = self.inner.get(key, etag)
        return data[: len(data) // 2] if self.truncate else data


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


@pytest.fixture
def noaa(s3) -> FakeNoaa:
    return FakeNoaa(s3)


@pytest.fixture
def bucket(s3) -> S3Bucket:
    return S3Bucket(client=s3)


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "data")
    yield s
    s.close()


def partition_state(store: Store) -> tuple[list[str], list[str]]:
    """What a failed check must leave behind: no snapshots, no staging leftovers."""
    snapshots = (
        sorted(str(p.relative_to(store.snapshots)) for p in store.snapshots.glob("*/*/*"))
        if store.snapshots.exists()
        else []
    )
    leftovers = sorted(p.name for p in store.staging.glob(".tmp-*")) if store.staging.exists() else []
    return snapshots, leftovers


# Real lines from ghcnd-stations.txt (2026-12-05), used to pin the fixed-width layout.
ATLANTA = "USW00013874  33.6297  -84.4422  308.2 GA ATLANTA HARTSFIELD-JACKSON INT         72219"
SYDNEY = "ASN00066062 -33.8607  151.2050   39.0    SYDNEY (OBSERVATORY HILL)              94768"
VOSTOK = "AYM00089606 -78.4500  106.8670 3488.0    VOSTOK                         GSN     89606"


def station_line(
    station_id: str,
    latitude: float = 33.0,
    longitude: float = -84.0,
    elevation: float = 300.0,
    name: str = "TEST STATION",
) -> str:
    """One line in NOAA's fixed-width layout (columns per the readme, 85 characters)."""
    line = f"{station_id:<11} {latitude:8.4f} {longitude:9.4f} {elevation:6.1f}    {name:<30}"
    return f"{line:<85}"


def put_stations(client, station_ids: list[str], extra: str = "") -> None:
    text = "\n".join(station_line(s) for s in station_ids) + extra + "\n"
    client.put_object(Bucket=BUCKET, Key="ghcnd-stations.txt", Body=text.encode("ascii"), ACL="public-read")


def stations_for(records: list[dict]) -> list[str]:
    return sorted({r["ID"] for r in records})
