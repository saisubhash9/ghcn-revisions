"""G2: the fingerprint depends on the values, not on file names, row order or file boundaries."""

import random

import duckdb
import pyarrow.parquet as pq
import pytest
from conftest import rows, table

from ghcn_revisions.fingerprint import fingerprint


def write(tmp_path, name, records, files):
    directory = tmp_path / name
    directory.mkdir()
    t = table(records)
    size = -(-t.num_rows // files)
    paths = []
    for part in range(files):
        path = directory / f"{part}.parquet"
        pq.write_table(t.slice(part * size, size), path)
        paths.append(path)
    return paths


def fp(tmp_path, name, records, files=3):
    with duckdb.connect() as con:
        return fingerprint(con, write(tmp_path, name, records, files))


def test_same_rows_in_another_order_and_split_match(tmp_path):
    records = rows(2024)
    shuffled = records[:]
    random.Random(7).shuffle(shuffled)

    assert fp(tmp_path, "a", records, files=3) == fp(tmp_path, "b", shuffled, files=5)


def test_null_and_blank_flags_mean_the_same(tmp_path):
    records = rows(2024)
    blank = [r | {"M_FLAG": ""} for r in records]

    assert fp(tmp_path, "a", records) == fp(tmp_path, "b", blank)


@pytest.mark.parametrize(
    "change",
    [
        {"DATA_VALUE": 999},  # a corrected value
        {"Q_FLAG": "X"},  # a flag-only correction
        {"OBS_TIME": "0800"},
        {"S_FLAG": "a"},
    ],
)
def test_any_single_change_is_detected(tmp_path, change):
    records = rows(2024)
    edited = records[:]
    edited[17] = records[17] | change

    assert fp(tmp_path, "a", records) != fp(tmp_path, "b", edited)


def test_a_withdrawn_row_is_detected(tmp_path):
    records = rows(2024)

    assert fp(tmp_path, "a", records) != fp(tmp_path, "b", records[:-1])


def test_the_algorithm_is_named_so_old_fingerprints_are_never_compared_with_new(tmp_path):
    assert fp(tmp_path, "a", rows(2024)).startswith("md5sum-v2:600:")


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (
            {"S_FLAG": "A", "OBS_TIME": "12|99"},
            {"S_FLAG": "A|12", "OBS_TIME": "99"},
        ),  # a separator inside a value
        ({"S_FLAG": "7"}, {"S_FLAG": "7 "}),  # trailing space is data, not formatting
        ({"S_FLAG": "~"}, {"S_FLAG": None}),  # no placeholder can collide with a real value
        ({"OBS_TIME": "-"}, {"OBS_TIME": None}),
    ],
)
def test_values_that_an_ambiguous_encoding_would_confuse_are_told_apart(tmp_path, first, second):
    records = rows(2024)
    a, b = records[:], records[:]
    a[3], b[3] = records[3] | first, records[3] | second

    assert fp(tmp_path, "a", a) != fp(tmp_path, "b", b)
