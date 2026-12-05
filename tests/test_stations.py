"""The fixed-width station list: a wrong offset would shift every coordinate, so real lines pin the layout."""

import pytest
from conftest import ATLANTA, SYDNEY, VOSTOK, station_line

from ghcn_revisions.stations import StationsError, parse


def test_real_lines_parse_to_the_known_places():
    stations = {r["station_id"]: r for r in parse("\n".join([ATLANTA, SYDNEY, VOSTOK])).to_pylist()}

    atlanta = stations["USW00013874"]
    assert (atlanta["latitude"], atlanta["longitude"], atlanta["elevation_m"]) == (33.6297, -84.4422, 308.2)
    assert (atlanta["state"], atlanta["name"], atlanta["wmo_id"]) == (
        "GA",
        "ATLANTA HARTSFIELD-JACKSON INT",
        "72219",
    )
    assert stations["ASN00066062"]["longitude"] == 151.205
    assert stations["AYM00089606"]["gsn_flag"] == "GSN"
    assert stations["AYM00089606"]["state"] is None


def test_unknown_elevation_becomes_null_not_a_number():
    (row,) = parse(station_line("USC00000001", elevation=-999.9)).to_pylist()
    assert row["elevation_m"] is None


@pytest.mark.parametrize(
    "text",
    [
        station_line("USC00000001") + "\n" + station_line("USC00000001"),  # duplicate id
        station_line("USC00000001", latitude=91.0),
        station_line("USC00000001", longitude=-181.0),
        "USC00000001  not-a-number",
        "",
    ],
)
def test_broken_station_lists_are_rejected(text):
    with pytest.raises(StationsError):
        parse(text)


def test_a_line_with_its_trailing_spaces_stripped_still_parses():
    (row,) = parse(station_line("USC00000001").rstrip()).to_pylist()
    assert row["station_id"] == "USC00000001" and row["wmo_id"] is None


def test_a_line_longer_than_the_layout_is_rejected():
    with pytest.raises(StationsError):
        parse(station_line("USC00000001") + "EXTRA")
