"""Opt-in checks against the real NOAA bucket: GHCN_LIVE=1 uv run pytest tests/test_live.py.
Not run in CI. They confirm the contract still matches what NOAA actually publishes."""

import os

import duckdb
import pytest

from ghcn_revisions.bucket import S3Bucket
from ghcn_revisions.contract import check_rows, check_schema
from ghcn_revisions.generation import download, files_in, pin
from ghcn_revisions.partitions import Partition

pytestmark = pytest.mark.skipif(os.environ.get("GHCN_LIVE") != "1", reason="set GHCN_LIVE=1 to hit NOAA")


def test_the_live_partition_matches_the_contract(tmp_path):
    bucket = S3Bucket()
    partition = Partition(2025, "PRCP")
    tmp = download(bucket, pin(bucket, partition), tmp_path)
    files = files_in(tmp)

    check_schema(files)
    with duckdb.connect() as con:
        report = check_rows(con, files, partition)

    assert report.rows > 1_000_000
    assert report.failed_qc / report.rows < 0.01  # blank Q_FLAG (passed) is the norm
    assert report.legacy_missing == 0
