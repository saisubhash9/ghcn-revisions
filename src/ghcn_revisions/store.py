"""Where the pipeline keeps its data, and the state database only the single writer may change.

data/                      default ~/ghcn-data, or $GHCN_DATA_DIR, or --data-dir
  state.duckdb             every partition check ever made (the evidence for the revision report)
  snapshots/<y>/<e>/<uuid>-<digest>/  verified copies, named by content: the first one of each partition and
                           every one that changed. Never modified, renamed or deleted once written.
  staging/                 temporary downloads; anything here is unverified and safe to delete
  .writer.lock             held for the whole run, so a scheduled and a manual run can't interleave

The default lives outside ~/Desktop and ~/Documents on purpose: macOS privacy controls block background
jobs (launchd) from those folders.
"""

from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import os
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import duckdb

from .partitions import Partition

GOOD_OUTCOMES = ("baseline", "same_generation", "renamed", "changed")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id      VARCHAR PRIMARY KEY,
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    command     VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS checks (
    run_id          VARCHAR NOT NULL,
    checked_at      TIMESTAMPTZ NOT NULL,
    year            INTEGER NOT NULL,
    element         VARCHAR NOT NULL,
    -- baseline | same_generation | renamed | changed | torn | missing | rejected | error
    outcome         VARCHAR NOT NULL,
    uuid            VARCHAR,
    files           INTEGER,
    bytes           BIGINT,
    newest_modified TIMESTAMPTZ,  -- NOAA's object timestamp: says when it rewrote, not whether values changed
    rows            BIGINT,
    stations        INTEGER,
    last_date       DATE,         -- newest observation date: the real freshness signal
    failed_qc       BIGINT,
    fingerprint     VARCHAR,
    inventory       VARCHAR,      -- digest of the listed (key, etag, size) triples; catches same-UUID edits
    attempts        INTEGER NOT NULL,
    seconds         DOUBLE NOT NULL,
    detail          VARCHAR
);
-- Databases created before the inventory column existed.
ALTER TABLE checks ADD COLUMN IF NOT EXISTS inventory VARCHAR;

-- Phase 2: published versions. A version is 'pending' from the moment its audit rows are written until the
-- CURRENT pointer names it; recovery then marks it 'published' or rolls it back ('rolled_back').
CREATE TABLE IF NOT EXISTS versions (
    version       INTEGER PRIMARY KEY,
    status        VARCHAR NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    published_at  TIMESTAMPTZ,
    detail        VARCHAR
);
-- One row per partition a version took in (or held back).
CREATE TABLE IF NOT EXISTS publishes (
    version        INTEGER NOT NULL,
    year           INTEGER NOT NULL,
    element        VARCHAR NOT NULL,
    kind           VARCHAR NOT NULL,  -- baseline | changed | held
    uuid           VARCHAR NOT NULL,
    fingerprint    VARCHAR NOT NULL,
    rows           BIGINT,
    inserts        BIGINT,
    value_updates  BIGINT,            -- the reading itself changed
    flag_updates   BIGINT,            -- same reading, different flags or observation time
    retractions    BIGINT,
    detail         VARCHAR
);
-- The audit (G3): every row a published version inserted, changed or withdrew. Baselines add none.
CREATE TABLE IF NOT EXISTS changes (
    version       INTEGER NOT NULL,
    year          INTEGER NOT NULL,
    element       VARCHAR NOT NULL,
    station_id    VARCHAR NOT NULL,
    obs_date      DATE NOT NULL,
    kind          VARCHAR NOT NULL,   -- insert | update | retract
    old_value     BIGINT,
    new_value     BIGINT,
    old_m_flag    VARCHAR,
    new_m_flag    VARCHAR,
    old_q_flag    VARCHAR,
    new_q_flag    VARCHAR,
    old_s_flag    VARCHAR,
    new_s_flag    VARCHAR,
    old_obs_time  VARCHAR,
    new_obs_time  VARCHAR
);
"""


def default_data_dir() -> Path:
    return Path(os.environ.get("GHCN_DATA_DIR") or Path.home() / "ghcn-data").expanduser()


class AnotherRunActive(Exception):
    pass


@dataclass(frozen=True)
class LastGood:
    uuid: str
    fingerprint: str
    inventory: str | None
    rows: int | None
    stations: int | None
    last_date: dt.date | None
    failed_qc: int | None

    def report(self) -> dict:
        """What an unchanged partition still contains, so its latest check shows real numbers."""
        return {
            "fingerprint": self.fingerprint,
            "rows": self.rows,
            "stations": self.stations,
            "last_date": self.last_date,
            "failed_qc": self.failed_qc,
        }


class Store:
    def __init__(self, root: Path):
        self.root = root
        self.snapshots = root / "snapshots"
        self.staging = root / "staging"
        root.mkdir(parents=True, exist_ok=True)
        self.db = duckdb.connect(str(root / "state.duckdb"))
        self.db.execute(_SCHEMA)

    def close(self) -> None:
        self.db.close()

    def snapshot_dir(self, partition: Partition, uuid: str, fingerprint: str) -> Path:
        """Content-addressed: <uuid>-<fingerprint digest>. If NOAA ever rewrote a generation without a new
        UUID, the new content gets its own folder, so a folder a published manifest points at is never
        renamed, changed or deleted."""
        digest = hashlib.md5(fingerprint.encode()).hexdigest()[:12]
        return self.snapshots / str(partition.year) / partition.element / f"{uuid}-{digest}"

    def last_good(self, partition: Partition) -> LastGood | None:
        row = self.db.execute(
            """SELECT uuid, fingerprint, inventory, rows, stations, last_date, failed_qc FROM checks
                WHERE year = ? AND element = ? AND outcome IN (SELECT unnest(?::VARCHAR[]))
                ORDER BY checked_at DESC LIMIT 1""",
            [partition.year, partition.element, list(GOOD_OUTCOMES)],
        ).fetchone()
        return LastGood(*row) if row else None

    def start_run(self, run_id: str, command: str) -> None:
        self.db.execute("INSERT INTO runs VALUES (?, ?, NULL, ?)", [run_id, _now(), command])

    def finish_run(self, run_id: str) -> None:
        self.db.execute("UPDATE runs SET finished_at = ? WHERE run_id = ?", [_now(), run_id])

    def record(
        self, run_id: str, partition: Partition, outcome: str, attempts: int, seconds: float, **fields
    ):
        columns = ["run_id", "checked_at", "year", "element", "outcome", "attempts", "seconds", *fields]
        values = [
            run_id,
            _now(),
            partition.year,
            partition.element,
            outcome,
            attempts,
            seconds,
            *fields.values(),
        ]
        placeholders = ", ".join("?" for _ in columns)
        self.db.execute(f"INSERT INTO checks ({', '.join(columns)}) VALUES ({placeholders})", values)


_held: list[int] = []  # file descriptors of the writer locks this process holds


@contextmanager
def writer_lock(root: Path):
    """An OS-level exclusive lock for the whole run. It is released automatically when the process dies, so a
    crash never leaves a stale lock behind. A child process that writes for the run (dbt) is handed the lock's
    file descriptor, so the lock outlives a killed parent until that child exits too (see held_locks)."""
    root.mkdir(parents=True, exist_ok=True)
    with open(root / ".writer.lock", "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            raise AnotherRunActive(f"another ghcn run holds {root / '.writer.lock'}") from e
        _held.append(handle.fileno())
        try:
            yield
        finally:
            _held.remove(handle.fileno())
            fcntl.flock(handle, fcntl.LOCK_UN)


def held_locks() -> tuple[int, ...]:
    """For subprocess pass_fds. A flock belongs to the open file, not the process: while a child still has the
    descriptor, the lock stays held. So if the parent is killed mid-build, the next run can't start (and roll
    back or rebuild that version) underneath a dbt that is still writing."""
    return tuple(_held)


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)
