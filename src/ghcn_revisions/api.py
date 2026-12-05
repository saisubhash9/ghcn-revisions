"""The read API (G4): each request reads one whole published version, even while the next is published.

A request resolves CURRENT once, when it arrives, and uses only that version: its manifest, its marts.duckdb
and its audit file, none of which is ever modified. Each response names its version, in the body and in the
X-GHCN-Version header. A client making several requests (the chart page) passes ?at=<version> to pin one.

The API never opens the writer's state.duckdb: DuckDB lets only one process write a database file, and a
reader must never block a capture. Everything it serves is under published/.

  GET /api/snapshot                     the live version: rows, stations, freshness, what it changed
  GET /api/stations?q=atlanta           station search by id or name
  GET /api/stations/{id}/series         one station's daily values, QC-passed and NOAA-flagged
  GET /api/stations/{id}/changes        every audited change to that station's readings
  GET /api/versions                     every published version and what it changed
  GET /api/versions/{v}/changes         that version's audit rows (inserted, corrected, withdrawn readings)
  GET /                                 the chart page
"""

from __future__ import annotations

import datetime as dt
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Annotated

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse

from . import published

WEB = Path(__file__).parent / "web"
KEEP_OPEN = 3  # versions whose marts stay open; older ones close once no request uses them
DUCKDB_CONFIG = {"memory_limit": "2GB", "threads": 8}


class Opened:
    """One published version's marts.duckdb, open read-only, and how many requests are using it."""

    def __init__(self, root: Path, version: int):
        self.version = version
        self.manifest = published.load(root, version)
        self.db = duckdb.connect(str(self.manifest.marts(root)), read_only=True, config=DUCKDB_CONFIG)
        self.users = 0
        self.retired = False


class Versions:
    def __init__(self, root: Path):
        self.root = root
        self._open: dict[int, Opened] = {}
        self._lock = threading.Lock()

    def pin(self, at: int | None = None) -> Opened:
        """The live version, or `at` if the client pinned one: a page makes several requests and must not mix
        versions across them. A pinned version is served while its marts exist (the last three)."""
        live = published.current_version(self.root)
        if live is None:
            raise HTTPException(503, "nothing has been published yet")
        version = live if at is None else at
        if version > live or not published.manifest_path(self.root, version).exists():
            raise HTTPException(404, f"{published.name(version)} is not a published version")
        if version == live and not published.load(self.root, version).marts(self.root).exists():
            raise HTTPException(503, f"{published.name(version)} is live but its marts are missing")
        # An older version is served only while its marts are kept (even if this process still has the pruned
        # file open), so every client sees the same rule.
        if version != live and not published.load(self.root, version).marts(self.root).exists():
            raise HTTPException(410, f"{published.name(version)} is no longer served; use the live one")
        with self._lock:
            opened = self._open.get(version)
            if opened is None:
                opened = self._open[version] = Opened(self.root, version)
            # Count this request first: evicting the version it just opened (an old one pinned with ?at=)
            # then only retires it, and it closes when this request is done instead of under it.
            opened.users += 1
            for old in sorted(self._open)[:-KEEP_OPEN]:
                self._retire(self._open.pop(old))
        return opened

    def release(self, opened: Opened) -> None:
        with self._lock:
            opened.users -= 1
            if opened.retired and opened.users == 0:
                opened.db.close()

    def _retire(self, opened: Opened) -> None:
        opened.retired = True
        if opened.users == 0:
            opened.db.close()

    def close(self) -> None:
        with self._lock:
            for opened in self._open.values():
                self._retire(opened)
            self._open.clear()


class Pinned:
    """What a request handler gets: one version and a cursor on its marts (a cursor per thread, as DuckDB
    requires)."""

    def __init__(self, opened: Opened):
        self.version = opened.version
        self.manifest = opened.manifest
        self.sql = opened.db.cursor()

    @property
    def name(self) -> str:
        return published.name(self.version)


def _pinned(request: Request, response: Response, at: str | None = None) -> Iterator[Pinned]:
    """The dependency every data route takes: pins one version for the whole request (`?at=v000007`, or the
    live one)."""
    versions: Versions = request.app.state.versions
    opened = versions.pin(_version_number(at) if at else None)
    try:
        p = Pinned(opened)
        try:
            response.headers["X-GHCN-Version"] = p.name
            yield p
        finally:
            p.sql.close()
    finally:
        versions.release(opened)


# Module level, not inside create_app: with postponed annotations FastAPI resolves this name in the module.
Snapshot = Annotated[Pinned, Depends(_pinned)]


def create_app(root: Path) -> FastAPI:
    app = FastAPI(
        title="ghcn-revisions", summary="NOAA GHCN-Daily, one consistent published version per request"
    )
    versions = Versions(root)
    app.state.versions = versions
    app.router.add_event_handler("shutdown", versions.close)

    @app.get("/api/snapshot")
    def snapshot(p: Snapshot) -> dict:
        stations, first, last = p.sql.execute(
            "SELECT count(*), min(first_date), max(last_date) FROM stations_observed"
        ).fetchone()
        m = p.manifest
        return {
            "version": p.name,
            "created_at": m.created_at,
            "partitions": len(m.partitions),
            "rows": sum(e.rows for e in m.partitions.values()),
            "stations": stations,
            "first_date": first,
            "newest_observation": last,
            "changes": m.changes,
        }

    @app.get("/api/stations")
    def stations(p: Snapshot, q: Annotated[str, Query(min_length=2, max_length=40)], limit: int = 20) -> dict:
        found = p.sql.execute(
            """SELECT station_id, name, state, latitude, longitude, elevation_m, first_date, last_date,
                      tmax_days, tmin_days, prcp_days
                 FROM stations_observed
                WHERE station_id = upper($q) OR name ILIKE '%' || $q || '%'
                ORDER BY station_id = upper($q) DESC, tmax_days + prcp_days DESC, station_id
                LIMIT $limit""",
            {"q": q, "limit": max(1, min(limit, 100))},
        )
        return {"version": p.name, "stations": _records(found)}

    @app.get("/api/stations/{station_id}/series")
    def series(
        p: Snapshot,
        station_id: str,
        start: dt.date | None = None,
        end: dt.date | None = None,
    ) -> dict:
        station_id = station_id.upper()  # NOAA's IDs are upper case
        station = p.sql.execute(
            "SELECT station_id, name, state, latitude, longitude, elevation_m FROM stations_observed "
            "WHERE station_id = $id",
            {"id": station_id},
        )
        meta = _records(station)
        if not meta:
            raise HTTPException(404, f"no observations for station {station_id} in {p.name}")
        # The raw layer, so NOAA-flagged readings can be shown next to the clean ones. A blank Q flag means
        # the reading passed NOAA's checks; values are tenths of °C or mm in the files.
        rows = p.sql.execute(
            """SELECT obs_date, element, raw_value / 10.0 AS value, q_flag
                 FROM stg_observations
                WHERE station_id = $id AND obs_date BETWEEN coalesce($start, DATE '1750-01-01')
                                                        AND coalesce($end, DATE '9999-12-31')
                ORDER BY obs_date, element""",
            {"id": station_id, "start": start, "end": end},
        ).fetchall()
        daily: dict[dt.date, dict] = {}
        flagged = []
        for day, element, value, q_flag in rows:
            if q_flag is None:
                daily.setdefault(day, {"date": day})[element.lower()] = value
            else:
                flagged.append({"date": day, "element": element, "value": value, "q_flag": q_flag})
        return {"version": p.name, "station": meta[0], "days": list(daily.values()), "flagged": flagged}

    @app.get("/api/stations/{station_id}/changes")
    def station_changes(p: Snapshot, station_id: str, limit: int = 500) -> dict:
        """Every audited change to this station's readings, in every version up to the pinned one."""
        station_id = station_id.upper()
        audits = []
        for v in range(1, p.version + 1):
            path = published.manifest_path(root, v)
            if path.exists() and (audit := published.load(root, v).audit):
                audits.append((published.name(v), str(root / audit)))
        if not audits:
            return {"version": p.name, "changes": []}
        with duckdb.connect() as db:
            found = db.execute(
                """SELECT 'v' || lpad(version::VARCHAR, 6, '0') AS version, element, obs_date, kind,
                          old_value, new_value, old_q_flag, new_q_flag
                     FROM read_parquet($files)
                    WHERE station_id = $id
                    ORDER BY version DESC, obs_date, element
                    LIMIT $limit""",
                {"files": [f for _, f in audits], "id": station_id, "limit": max(1, min(limit, 5000))},
            )
            return {"version": p.name, "changes": _records(found)}

    @app.get("/api/versions")
    def history(p: Snapshot, limit: int = 30) -> dict:
        out = []
        for v in range(p.version, 0, -1):
            if len(out) == max(1, min(limit, 1000)):
                break
            path = published.manifest_path(root, v)
            if not path.exists():  # rolled back: never published
                continue
            m = published.load(root, v)
            out.append({"version": published.name(v), "created_at": m.created_at, "changes": m.changes})
        return {"version": p.name, "versions": out}

    @app.get("/api/versions/{version}/changes")
    def changes(p: Snapshot, version: str, station: str | None = None, limit: int = 200) -> dict:
        number = _version_number(version)
        if number > p.version or not published.manifest_path(root, number).exists():
            raise HTTPException(404, f"{version} is not a published version")
        m = published.load(root, number)
        if not m.audit:
            return {"version": p.name, "of": published.name(number), "changes": []}
        with duckdb.connect() as db:
            found = db.execute(
                """SELECT year, element, station_id, obs_date, kind, old_value, new_value,
                          old_q_flag, new_q_flag, old_m_flag, new_m_flag, old_obs_time, new_obs_time
                     FROM read_parquet($path)
                    WHERE $station IS NULL OR station_id = $station
                    ORDER BY year, element, station_id, obs_date
                    LIMIT $limit""",
                {
                    "path": str(root / m.audit),
                    "station": station.upper() if station else None,
                    "limit": max(1, min(limit, 5000)),
                },
            )
            return {"version": p.name, "of": published.name(number), "changes": _records(found)}

    @app.get("/", include_in_schema=False)
    def page() -> FileResponse:
        return FileResponse(WEB / "index.html")

    return app


def _records(cursor) -> list[dict]:
    columns = [d[0] for d in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def _version_number(text: str) -> int:
    try:
        return int(text.lstrip("v"))
    except ValueError:
        raise HTTPException(404, f"not a version: {text}") from None
