import datetime as dt

import pytest

from ghcn_revisions.partitions import Partition, parse_elements, parse_years, partitions

TODAY = dt.date(2026, 12, 5)


def test_prefix_matches_the_bucket_layout():
    assert Partition(2024, "TMAX").prefix == "parquet/by_year/YEAR=2024/ELEMENT=TMAX/"


def test_prefix_ends_with_a_slash_so_it_cannot_match_a_longer_element_name():
    assert Partition(2024, "TMAX").prefix.endswith("ELEMENT=TMAX/")


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        ("2024", [2024]),
        ("2016-2018", [2016, 2017, 2018]),
        ("2020, 2016,2020", [2016, 2020]),
        ("2025-2026,2016", [2016, 2025, 2026]),
    ],
)
def test_parse_years(spec, expected):
    assert parse_years(spec, today=TODAY) == expected


@pytest.mark.parametrize("spec", ["2027", "1700", "2020-2016", "", "2016,,2017", "twenty"])
def test_parse_years_rejects_bad_input(spec):
    with pytest.raises(ValueError):
        parse_years(spec, today=TODAY)


def test_parse_elements_normalizes_and_dedupes():
    assert parse_elements("tmax, PRCP,TMAX") == ["TMAX", "PRCP"]


@pytest.mark.parametrize("spec", ["SNOW", "", "TMAX,TAVG"])
def test_parse_elements_rejects_unsupported(spec):
    with pytest.raises(ValueError):
        parse_elements(spec)


def test_partitions_cover_every_year_and_element_once_in_order():
    result = partitions([2017, 2016], ["PRCP", "TMAX"])
    assert result == [
        Partition(2016, "PRCP"),
        Partition(2016, "TMAX"),
        Partition(2017, "PRCP"),
        Partition(2017, "TMAX"),
    ]
