"""A stand-in for NOAA's bucket, for the tests and the offline demo. Needs the dev dependencies (moto).

FakeNoaa publishes generations the way NOAA does: <uuid>_<n>.snappy.parquet files, then the previous
generation deleted. `serve()` runs it as a local S3 server, so a separate `ghcn` process (a crash test, the
Airflow DAG, the demo) reads it through the same code as the real bucket, with GHCN_S3_ENDPOINT_URL set.
"""

from __future__ import annotations

import io
import logging
import socket
import urllib.request
import uuid as uuidlib
from collections.abc import Iterator
from contextlib import contextmanager

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from .bucket import ENDPOINT_VARIABLE
from .partitions import BUCKET, Partition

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
STATIONS_KEY = "ghcnd-stations.txt"


def table(records: list[dict], schema: pa.Schema = SCHEMA) -> pa.Table:
    return pa.Table.from_pylist(records, schema=schema)


def parquet_bytes(t: pa.Table) -> bytes:
    sink = io.BytesIO()
    pq.write_table(t, sink, compression="snappy")
    return sink.getvalue()


def station_line(
    station_id: str,
    latitude: float = 33.0,
    longitude: float = -84.0,
    elevation: float = 300.0,
    name: str = "TEST STATION",
    state: str = "",
) -> str:
    """One line in NOAA's fixed-width layout (columns per the readme, 85 characters)."""
    line = f"{station_id:<11} {latitude:8.4f} {longitude:9.4f} {elevation:6.1f} {state:<2} {name:<30}"
    return f"{line:<85}"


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
        records: list[dict] | pa.Table,
        files: int = 3,
        keep_old: bool = False,
        schema: pa.Schema = SCHEMA,
        uuid: str | None = None,
    ) -> str:
        """Uploads a new generation split across `files` files, then deletes the previous one."""
        old = self.keys(partition)
        uuid = uuid or uuidlib.uuid4().hex
        t = records if isinstance(records, pa.Table) else table(records, schema)
        size = max(1, -(-t.num_rows // files))
        for part in range(files):
            self.put(partition, uuid, part, t.slice(part * size, size))
        if not keep_old:
            for key in old:
                if not key.startswith(f"{partition.prefix}{uuid}_"):
                    self.client.delete_object(Bucket=BUCKET, Key=key)
        return uuid

    def put_stations(self, lines: list[str]) -> None:
        body = ("\n".join(lines) + "\n").encode("ascii")
        self.client.put_object(Bucket=BUCKET, Key=STATIONS_KEY, Body=body, ACL="public-read")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def serve() -> Iterator[tuple[str, FakeNoaa]]:
    """A local S3 server holding an empty NOAA bucket. Yields its URL (for GHCN_S3_ENDPOINT_URL) and a
    FakeNoaa to publish into it."""
    from moto.server import ThreadedMotoServer

    logging.getLogger("werkzeug").setLevel(logging.ERROR)  # one log line per request otherwise
    port = _free_port()
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    url = f"http://127.0.0.1:{port}"
    try:
        client = boto3.client(
            "s3",
            endpoint_url=url,
            region_name="us-east-1",
            aws_access_key_id="fake",
            aws_secret_access_key="fake",
        )
        client.create_bucket(Bucket=BUCKET)
        yield url, FakeNoaa(client)
    finally:
        server.stop()


def reset(url: str) -> None:
    """Empties the server (moto's own admin endpoint)."""
    urllib.request.urlopen(urllib.request.Request(f"{url}/moto-api/reset", method="POST"))


__all__ = [
    "ENDPOINT_VARIABLE",
    "FakeNoaa",
    "SCHEMA",
    "parquet_bytes",
    "reset",
    "serve",
    "station_line",
    "table",
]
