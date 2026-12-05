"""Publishing a new version (G3, G4): diff, audit, build, check, then one atomic swap.

  1. Recover: a version left 'pending' by a killed run is marked published if CURRENT already names it
     (the swap happened), and rolled back otherwise.
  2. Find partitions whose newest verified snapshot isn't the published one. Nothing pending means no new
     version: re-running publish is a no-op.
  3. In one transaction: a 'pending' version row, the diff of every changed partition into `changes`, and a
     `publishes` row each. A partition whose diff retracts too much is held back, not published (a partial
     NOAA publish must never become mass deletes).
  4. Write the manifest, build marts.duckdb with dbt. A failing dbt test rolls the version back.
  5. Replace CURRENT: the commit point. Then mark the version published and prune old marts.

A crash anywhere before 5 leaves readers on the previous version, and recovery removes the pending one. A
crash after 5 leaves the new version live, and recovery records that.
"""

from __future__ import annotations

import datetime as dt
import shutil
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path

from . import diff, faults, published, stations
from .bucket import Bucket
from .generation import files_in
from .marts import build
from .partitions import Partition
from .published import Entry, Manifest
from .store import Store

KEEP_MARTS = 3  # versions whose marts.duckdb stay on disk; manifests and the audit are kept forever


class PublishBlocked(Exception):
    """dbt's data tests failed: the version was rolled back and readers stay on the previous one."""

    def __init__(self, version: int, failures: list[str]):
        super().__init__(f"version {version} rolled back, data tests failed: " + "; ".join(failures))
        self.failures = failures


@dataclass
class PartitionResult:
    partition: Partition
    kind: str  # baseline | changed | held
    rows: int
    counts: diff.Counts = field(default_factory=diff.Counts)
    detail: str | None = None


@dataclass
class Result:
    version: int | None  # None: nothing new to publish
    partitions: list[PartitionResult] = field(default_factory=list)
    stations_changed: bool = False
    recovered: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    marts_seconds: float = 0.0


@dataclass(frozen=True)
class Candidate:
    partition: Partition
    uuid: str
    fingerprint: str
    rows: int
    snapshot: Path


def recover(store: Store, root: Path) -> list[str]:
    live = published.current_version(root)
    notes = []
    for (version,) in store.db.execute(
        "SELECT version FROM versions WHERE status = 'pending' ORDER BY version"
    ).fetchall():
        if version == live:
            _mark_published(store, version)
            notes.append(f"v{version}: CURRENT already named it, marked published")
        else:
            _roll_back(store, root, version, "interrupted before the swap")
            notes.append(f"v{version}: interrupted before the swap, rolled back")
    return notes


def candidates(store: Store, manifest: Manifest | None) -> list[Candidate]:
    """The newest kept snapshot per partition (baseline or changed) that differs from the published one."""
    rows = store.db.execute(
        """SELECT year, element, uuid, fingerprint, rows FROM checks
            WHERE outcome IN ('baseline', 'changed')
          QUALIFY row_number() OVER (PARTITION BY year, element ORDER BY checked_at DESC) = 1
            ORDER BY year, element"""
    ).fetchall()
    out = []
    for year, element, uuid, fp, n in rows:
        partition = Partition(year, element)
        entry = manifest.partitions.get(str(partition)) if manifest else None
        if entry and entry.fingerprint == fp:
            continue
        snapshot = store.snapshot_dir(partition, uuid, fp)
        if files_in(snapshot):
            out.append(Candidate(partition, uuid, fp, n, snapshot))
    return out


def publish(
    bucket: Bucket,
    store: Store,
    root: Path,
    allow_large_retractions: bool = False,
    max_retraction_share: float = 0.01,
    fault: Callable[[str], None] = lambda point: faults.point(f"publish:{point}"),
) -> Result:
    result = Result(version=None, recovered=recover(store, root))
    previous = published.current(root)
    pending = candidates(store, previous)
    # Station metadata must not hold observations hostage: if the list can't be read, keep the previous one.
    try:
        station_file = stations.fetch(bucket)
    except Exception as e:
        station_file = None
        result.warnings.append(f"station list not updated, keeping the previous one: {type(e).__name__}: {e}")
    stations_changed = station_file is not None and (
        not previous or not previous.stations or previous.stations["etag"] != station_file.etag
    )
    if not pending and not stations_changed:
        return result

    version = (store.db.execute("SELECT coalesce(max(version), 0) FROM versions").fetchone()[0]) + 1
    manifest = Manifest(
        version=version,
        created_at=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        partitions=dict(previous.partitions) if previous else {},
        stations=previous.stations if previous else None,
    )

    store.db.execute("BEGIN TRANSACTION")
    try:
        store.db.execute("INSERT INTO versions VALUES (?, 'pending', ?, NULL, NULL)", [version, _now()])
        for c in pending:
            outcome = _take_in(
                store, root, version, c, manifest, allow_large_retractions, max_retraction_share
            )
            result.partitions.append(outcome)
        store.db.execute("COMMIT")
    except BaseException:
        store.db.execute("ROLLBACK")
        raise
    fault("after_audit")

    if stations_changed:
        path = Path("published") / "stations" / f"{station_file.etag}.parquet"
        stations.write(station_file.table, root / path)
        manifest.stations = {"etag": station_file.etag, "path": str(path)}
    taken = [p for p in result.partitions if p.kind != "held"]
    if not taken and not stations_changed:  # everything was held back: no new version
        _roll_back(store, root, version, "every changed partition was held back", keep_holds=True)
        return result
    manifest.changes = {
        str(p.partition): {"kind": p.kind, "rows": p.rows, **asdict(p.counts)} for p in result.partitions
    }
    if any(p.counts.total and p.kind == "changed" for p in result.partitions):
        manifest.audit = str(_export_audit(store, root, version).relative_to(root))
    published.write_manifest(root, manifest)
    fault("after_manifest")

    marts = build(root, manifest)
    result.marts_seconds = marts.seconds
    result.warnings += marts.warnings
    if not marts.success:
        _roll_back(store, root, version, "data tests failed")
        raise PublishBlocked(version, marts.failures)
    fault("after_marts")

    published.set_current(root, version)  # the commit point
    fault("after_swap")
    _mark_published(store, version)
    _prune_marts(store, root)
    result.version = version
    result.stations_changed = stations_changed
    return result


def _take_in(store, root, version, c: Candidate, manifest, allow_large, max_share) -> PartitionResult:
    key = str(c.partition)
    old = manifest.partitions.get(key)
    new_files = files_in(c.snapshot)
    if old is None:
        kind, counts, detail = "baseline", diff.Counts(), None
    else:
        counts = diff.record(store.db, version, c.partition, [root / f for f in old.files], new_files)
        limit = max(100, int(old.rows * max_share))
        if counts.retractions > limit and not allow_large:
            diff.discard(store.db, version, c.partition)
            kind = "held"
            detail = (
                f"{counts.retractions:,} retractions exceed {limit:,} "
                f"({max_share:.0%} of {old.rows:,} rows): possibly a partial NOAA publish; "
                "rerun with --allow-large-retractions after checking"
            )
        else:
            kind, detail = "changed", None
    store.db.execute(
        "INSERT INTO publishes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [version, c.partition.year, c.partition.element, kind, c.uuid, c.fingerprint, c.rows,
         counts.inserts, counts.value_updates, counts.flag_updates, counts.retractions, detail],
    )  # fmt: skip
    if kind != "held":
        manifest.partitions[key] = Entry(
            c.partition.year,
            c.partition.element,
            c.uuid,
            c.fingerprint,
            c.rows,
            [str(f.relative_to(root)) for f in new_files],
        )
    return PartitionResult(c.partition, kind, c.rows, counts, detail)


def _export_audit(store: Store, root: Path, version: int) -> Path:
    """Readers (the API) get the audit as a file, so they never open the writer's database."""
    path = published.audit_path(root, version)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    store.db.execute(
        f"""COPY (SELECT * FROM changes WHERE version = {int(version)}
                   ORDER BY year, element, station_id, obs_date)
            TO '{_sql_string(tmp)}' (FORMAT parquet)"""
    )
    tmp.rename(path)
    return path


def _sql_string(path: Path) -> str:
    return str(path).replace("'", "''")


def _mark_published(store: Store, version: int) -> None:
    store.db.execute(
        "UPDATE versions SET status = 'published', published_at = ? WHERE version = ?", [_now(), version]
    )


def _roll_back(
    store: Store,
    root: Path,
    version: int,
    reason: str,
    keep_holds: bool = False,
    fault: Callable[[str], None] = lambda point: faults.point(f"publish:{point}"),
) -> None:
    """Undoes a version that never went live. A hold is kept on request: it is what someone has to look at.

    Files first, status last: if this is killed halfway, the version is still 'pending', so the next
    recovery finishes the job. The other order could leave a 'rolled_back' version whose manifest readers
    still find."""
    published.manifest_path(root, version).unlink(missing_ok=True)
    published.audit_path(root, version).unlink(missing_ok=True)
    shutil.rmtree(published.published_dir(root) / "versions" / published.name(version), ignore_errors=True)
    fault("rollback_files_removed")
    store.db.execute("BEGIN TRANSACTION")
    try:
        store.db.execute("DELETE FROM changes WHERE version = ?", [version])
        store.db.execute(
            "DELETE FROM publishes WHERE version = ? AND (NOT ? OR kind <> 'held')", [version, keep_holds]
        )
        store.db.execute(
            "UPDATE versions SET status = 'rolled_back', detail = ? WHERE version = ?", [reason, version]
        )
        store.db.execute("COMMIT")
    except BaseException:
        store.db.execute("ROLLBACK")
        raise


def _prune_marts(store: Store, root: Path) -> None:
    keep = {
        published.name(v)
        for (v,) in store.db.execute(
            "SELECT version FROM versions WHERE status = 'published' ORDER BY version DESC LIMIT ?",
            [KEEP_MARTS],
        ).fetchall()
    }
    versions_dir = published.published_dir(root) / "versions"
    for directory in versions_dir.iterdir() if versions_dir.exists() else []:
        if directory.name not in keep:
            shutil.rmtree(directory, ignore_errors=True)


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)
