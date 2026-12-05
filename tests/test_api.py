"""G4 from a reader's side: the API serves one whole published version per request, also while the next
version is being published, after a crash mid-publish, and after old marts are pruned."""

import socket
import threading
import time

import httpx
import pytest
import uvicorn
from conftest import put_stations, rows, stations_for
from fastapi.testclient import TestClient
from test_publish import PRCP, TMAX, Crash, corrected, crash_at, run

from ghcn_revisions import published
from ghcn_revisions.api import Pinned, Versions, create_app
from ghcn_revisions.publish import publish

STATION = "USW00000000"  # rows() gives it 150 on every day: 15.0 °C


@pytest.fixture
def world(noaa, bucket, store):
    tmax = rows(2024, value=150)
    noaa.publish(TMAX, tmax)
    noaa.publish(PRCP, rows(2024, value=30))
    put_stations(noaa.client, stations_for(tmax))
    run(bucket, store)
    assert publish(bucket, store, store.root).version == 1
    return {"tmax": tmax}


def correct_and_capture(world, noaa, bucket, store):
    """NOAA corrects STATION on 2024-01-06 (25.1 °C), flags 2024-01-07 and withdraws 2024-01-09."""
    noaa.publish(TMAX, corrected(world["tmax"]))
    run(bucket, store)


def tmax_by_day(body):
    return {str(d["date"]): d.get("tmax") for d in body["days"]}


def check_one_version(body):
    """A series must be all v1 or all v2: never v1's label on v2's values, or a mix of both."""
    days = tmax_by_day(body)
    if body["version"] == "v000001":
        assert (days["2024-01-06"], days["2024-01-07"], days["2024-01-09"]) == (15.0, 15.0, 15.0)
        assert body["flagged"] == []
    else:
        assert body["version"] == "v000002"
        assert days["2024-01-06"] == 25.1
        # Flagged, and withdrawn: no clean TMAX (the day stays, with its PRCP).
        assert days["2024-01-07"] is None and days["2024-01-09"] is None
        assert [(str(f["date"]), f["q_flag"]) for f in body["flagged"]] == [("2024-01-07", "X")]


def test_snapshot_search_and_series(world, store):
    with TestClient(create_app(store.root)) as api:
        snap = api.get("/api/snapshot")
        assert snap.status_code == 200 and snap.headers["X-GHCN-Version"] == "v000001"
        body = snap.json()
        assert (body["partitions"], body["rows"], body["stations"]) == (2, 1200, 20)
        assert body["newest_observation"] == "2024-02-02"

        found = api.get("/api/stations", params={"q": "usw00000000"}).json()["stations"]
        assert found[0]["station_id"] == STATION and found[0]["name"] == "TEST STATION"
        assert api.get("/api/stations", params={"q": "test sta"}).json()["stations"][0]["tmax_days"] == 30

        series = api.get(
            f"/api/stations/{STATION}/series", params={"start": "2024-01-05", "end": "2024-01-07"}
        )
        assert [(d["date"], d["tmax"], d["prcp"]) for d in series.json()["days"]] == [
            ("2024-01-05", 15.0, 3.0),
            ("2024-01-06", 15.0, 3.0),
            ("2024-01-07", 15.0, 3.0),
        ]
        assert api.get("/api/stations/XX000000000/series").status_code == 404


def test_versions_and_their_audit_rows(world, noaa, bucket, store):
    correct_and_capture(world, noaa, bucket, store)
    assert publish(bucket, store, store.root).version == 2

    with TestClient(create_app(store.root)) as api:
        history = api.get("/api/versions").json()["versions"]
        assert [v["version"] for v in history] == ["v000002", "v000001"]
        assert history[0]["changes"]["2024/TMAX"] | {"rows": None} == {
            "kind": "changed",
            "rows": None,
            "inserts": 1,
            "value_updates": 1,
            "flag_updates": 2,
            "retractions": 1,
        }
        assert history[1]["changes"]["2024/TMAX"]["kind"] == "baseline"

        audit = api.get("/api/versions/v000002/changes", params={"station": STATION}).json()["changes"]
        assert [
            (a["obs_date"], a["kind"], a["old_value"], a["new_value"], a["new_q_flag"]) for a in audit
        ] == [
            ("2024-01-06", "update", 150, 251, None),
            ("2024-01-07", "update", 150, 150, "X"),
            ("2024-01-08", "update", 150, 150, None),
            ("2024-01-09", "retract", 150, None, None),
        ]
        assert api.get("/api/versions/v000001/changes").json()["changes"] == []  # a baseline audits nothing
        assert api.get("/api/versions/v000003/changes").status_code == 404  # not published (yet)

        mine = api.get(f"/api/stations/{STATION}/changes").json()["changes"]
        assert [(c["version"], c["obs_date"], c["kind"]) for c in mine][:2] == [
            ("v000002", "2024-01-06", "update"),
            ("v000002", "2024-01-07", "update"),
        ]
        # A page pins the version it started on, for every request it makes.
        old = api.get(f"/api/stations/{STATION}/series", params={"at": "v000001"}).json()
        assert old["version"] == "v000001" and tmax_by_day(old)["2024-01-06"] == 15.0
        assert api.get("/api/snapshot", params={"at": "v000009"}).status_code == 404


def test_a_request_pinned_before_the_swap_finishes_on_its_version(world, noaa, bucket, store):
    """The mechanism, without timing: a request pins v1, v2 is published mid-request, the request still reads
    v1 to the end. The next request gets v2."""
    versions = Versions(store.root)
    opened = versions.pin()
    correct_and_capture(world, noaa, bucket, store)
    assert publish(bucket, store, store.root).version == 2

    query = """SELECT raw_value FROM stg_observations
                WHERE station_id = ? AND element = 'TMAX' AND obs_date = DATE '2024-01-06'"""
    mid_request = Pinned(opened)
    assert (mid_request.name, mid_request.sql.execute(query, [STATION]).fetchall()) == ("v000001", [(150,)])
    mid_request.sql.close()
    versions.release(opened)
    next_request = Pinned(versions.pin())
    assert (next_request.name, next_request.sql.execute(query, [STATION]).fetchall()) == ("v000002", [(251,)])
    versions.close()


def test_pinning_an_old_version_while_newer_ones_are_open(world, noaa, bucket, store, monkeypatch):
    """With the cache full of newer versions, the old version a request opens is evicted at once. It must stay
    open until that request is done, not be closed under it."""
    monkeypatch.setattr("ghcn_revisions.api.KEEP_OPEN", 1)
    correct_and_capture(world, noaa, bucket, store)
    assert publish(bucket, store, store.root).version == 2

    with TestClient(create_app(store.root)) as api:
        assert api.get("/api/snapshot").json()["version"] == "v000002"  # v2 fills the cache
        old = api.get(f"/api/stations/{STATION}/series", params={"at": "v000001"})
        again = api.get(f"/api/stations/{STATION}/series", params={"at": "v000001"})

    assert (old.status_code, again.status_code) == (200, 200)
    assert tmax_by_day(old.json())["2024-01-06"] == 15.0


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def server(store):
    """The real thing: uvicorn on a local port, in a thread, serving the data directory."""
    port = free_port()
    instance = uvicorn.Server(uvicorn.Config(create_app(store.root), port=port, log_level="warning"))
    thread = threading.Thread(target=instance.run, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 10
    while not instance.started:
        assert time.monotonic() < deadline
        time.sleep(0.02)
    yield url
    instance.should_exit = True
    thread.join(10)


def test_readers_see_one_whole_version_while_the_next_is_published(world, noaa, bucket, store, server):
    correct_and_capture(world, noaa, bucket, store)
    seen, errors, stop = [], [], threading.Event()

    def reader():
        with httpx.Client(base_url=server, timeout=30) as client:
            while not stop.is_set():
                try:
                    response = client.get(f"/api/stations/{STATION}/series")
                    assert response.status_code == 200, response.text
                    body = response.json()
                    assert response.headers["X-GHCN-Version"] == body["version"]
                    check_one_version(body)
                    seen.append(body["version"])
                except Exception as e:  # collected, so a failure is reported instead of lost in a thread
                    errors.append(e)

    def wait_for(n):
        deadline = time.monotonic() + 60
        while len(seen) < n and not errors and time.monotonic() < deadline:
            time.sleep(0.01)

    readers = [threading.Thread(target=reader) for _ in range(4)]
    for r in readers:
        r.start()
    try:
        wait_for(20)  # readers are running before the publish starts
        assert publish(bucket, store, store.root).version == 2
        wait_for(len(seen) + 20)  # and keep running after the swap
    finally:
        stop.set()
    for r in readers:
        r.join(30)

    assert errors == []
    assert seen[0] == "v000001" and seen[-1] == "v000002"
    switched = seen.index("v000002")
    # Once a reader saw v2, nobody started a request on v1 after it (CURRENT only moves forward). A request
    # already in flight on v1 may finish just after, so allow a few stragglers right at the switch.
    assert seen[switched:].count("v000001") <= len(readers)


def test_a_crashed_publish_leaves_the_api_on_the_old_version(world, noaa, bucket, store, server):
    correct_and_capture(world, noaa, bucket, store)
    with pytest.raises(Crash):
        publish(bucket, store, store.root, fault=crash_at("after_marts"))  # dbt done, swap never happened

    body = httpx.get(f"{server}/api/stations/{STATION}/series").json()

    assert body["version"] == "v000001"
    check_one_version(body)
    assert httpx.get(f"{server}/api/versions").json()["versions"][0]["version"] == "v000001"


def test_the_api_keeps_working_when_old_marts_are_pruned(world, noaa, bucket, store, server):
    httpx.get(f"{server}/api/snapshot")  # v1's marts are now open in the server
    for extra in range(4):  # four more versions: v1's marts are pruned (the last 3 are kept)
        put_stations(noaa.client, stations_for(world["tmax"]) + [f"CA00000000{extra}"])
        publish(bucket, store, store.root)
    assert not published.load(store.root, 1).marts(store.root).exists()

    body = httpx.get(f"{server}/api/stations/{STATION}/series").json()
    gone = httpx.get(f"{server}/api/snapshot", params={"at": "v000001"})

    assert gone.status_code == 410  # pinned to a version whose marts were pruned: the client reloads
    assert body["version"] == "v000005"
    check_one_version(body | {"version": "v000001"})  # same observations, new station lists only
