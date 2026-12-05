"""Read-only access to NOAA's bucket behind a two-method interface, so tests can wrap it to inject the
faults NOAA's daily rewrite causes (objects deleted or replaced between our listing and our read)."""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from typing import Protocol

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

from .partitions import BUCKET


@dataclass(frozen=True)
class ObjectInfo:
    key: str
    etag: str  # without the surrounding quotes S3 returns
    size: int
    last_modified: dt.datetime


class ObjectChanged(Exception):
    """The object was replaced after we listed it (S3 answered 412 to our If-Match)."""


class ObjectMissing(Exception):
    """The object was deleted after we listed it (404)."""


class Bucket(Protocol):
    def list(self, prefix: str) -> list[ObjectInfo]: ...

    def get(self, key: str, etag: str) -> bytes: ...


# Points the pipeline at a local stand-in for NOAA's bucket (the crash tests, the Airflow test and `make demo`
# run one). Never set in production.
ENDPOINT_VARIABLE = "GHCN_S3_ENDPOINT_URL"


def anonymous_client():
    """NOAA's bucket is public: unsigned requests, no AWS account or credentials."""
    config = Config(signature_version=UNSIGNED, retries={"max_attempts": 5, "mode": "standard"})
    endpoint = os.environ.get(ENDPOINT_VARIABLE) or None
    return boto3.client("s3", region_name="us-east-1", config=config, endpoint_url=endpoint)


class S3Bucket:
    def __init__(self, name: str = BUCKET, client=None):
        self.name = name
        self.client = client or anonymous_client()

    def list(self, prefix: str) -> list[ObjectInfo]:
        objects = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.name, Prefix=prefix):
            for o in page.get("Contents", []):
                objects.append(ObjectInfo(o["Key"], o["ETag"].strip('"'), o["Size"], o["LastModified"]))
        return objects

    def get(self, key: str, etag: str) -> bytes:
        """Reads the object only if it is still the version we listed (If-Match on its ETag)."""
        try:
            response = self.client.get_object(Bucket=self.name, Key=key, IfMatch=f'"{etag}"')
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            if code in ("PreconditionFailed", "412"):
                raise ObjectChanged(key) from e
            if code in ("NoSuchKey", "404"):
                raise ObjectMissing(key) from e
            raise
        return response["Body"].read()
