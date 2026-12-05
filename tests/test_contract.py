"""G5: a partition that breaks the data contract is rejected whole, and nothing is kept."""

import datetime as dt

import pyarrow as pa
from conftest import SCHEMA, partition_state, rows

from ghcn_revisions.capture import check_partition
from ghcn_revisions.partitions import Partition

NOW = dt.timedelta(0)  # moto's objects are brand new; production waits 10 minutes
P = Partition(2024, "PRCP")


def check(bucket, store):
    return check_partition(bucket, store, P, retries=1, retry_wait=0, settle=NOW, sleep=lambda s: None)


def test_a_valid_partition_is_kept_with_its_report(noaa, bucket, store):
    records = rows(2024, stations=20, days=30)
    records[0] |= {"Q_FLAG": "X"}  # NOAA failed it: kept in the raw data, counted
    records[1] |= {"M_FLAG": "T", "DATA_VALUE": 0}  # trace precipitation, not missing
    noaa.publish(P, records)

    result = check(bucket, store)

    assert result.outcome == "baseline"
    f = result.fields
    assert (f["rows"], f["stations"], f["failed_qc"]) == (600, 20, 1)
    assert str(f["last_date"]) == "2024-02-02"
    assert len(partition_state(store)[0]) == 1


def test_schema_drift_is_rejected(noaa, bucket, store):
    drifted = pa.schema([*SCHEMA, ("ELEMENT", pa.string())])
    noaa.publish(P, [r | {"ELEMENT": "PRCP"} for r in rows(2024)], schema=drifted)

    result = check(bucket, store)

    assert result.outcome == "rejected"
    assert "differs from the contract" in result.detail
    assert partition_state(store) == ([], [])


def test_a_changed_column_type_is_rejected(noaa, bucket, store):
    as_double = pa.schema(
        [f if f.name != "DATA_VALUE" else pa.field("DATA_VALUE", pa.float64()) for f in SCHEMA]
    )
    noaa.publish(P, rows(2024), schema=as_double)

    assert check(bucket, store).outcome == "rejected"


def test_duplicate_keys_are_rejected_not_deduplicated(noaa, bucket, store):
    records = rows(2024)
    records.append(dict(records[0]))
    noaa.publish(P, records)

    result = check(bucket, store)

    assert result.outcome == "rejected"
    assert "1 duplicate (ID, DATE) keys" in result.detail


def test_a_date_from_another_year_is_rejected(noaa, bucket, store):
    records = rows(2024)
    records[5] |= {"DATE": "20230105"}
    noaa.publish(P, records)

    result = check(bucket, store)

    assert result.outcome == "rejected"
    assert "not YYYYMMDD in 2024" in result.detail


def test_an_unknown_quality_flag_is_rejected(noaa, bucket, store):
    records = rows(2024)
    records[3] |= {"Q_FLAG": "Q"}  # not in NOAA's documented list
    noaa.publish(P, records)

    result = check(bucket, store)

    assert result.outcome == "rejected"
    assert "unknown quality flags" in result.detail


def test_a_corrupt_file_is_rejected(noaa, bucket, store):
    generation = noaa.publish(P, rows(2024), files=2)
    noaa.client.put_object(
        Bucket="noaa-ghcn-pds", Key=f"{P.prefix}{generation}_1.snappy.parquet", Body=b"not parquet"
    )

    result = check(bucket, store)

    assert result.outcome == "rejected"
    assert "not readable Parquet" in result.detail
    assert partition_state(store) == ([], [])
