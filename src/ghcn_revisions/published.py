"""The published dataset, as readers see it (G4).

data/published/
  CURRENT                  one line, e.g. "v000007": the live version. Replaced atomically; the commit point.
  manifests/v000007.json   which verified snapshot each partition uses, plus the stations file
  versions/v000007/        marts.duckdb, built by dbt over exactly those files
  audit/v000007.parquet    every row this version inserted, corrected or withdrew (kept forever)
  stations/<etag>.parquet  parsed station metadata

A reader resolves CURRENT once, then uses only that manifest's files. Snapshots and manifests are never
modified after they are written, so a reader sees one whole version even while the next one is published.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path


def name(version: int) -> str:
    return f"v{version:06d}"


@dataclass
class Entry:
    year: int
    element: str
    uuid: str
    fingerprint: str
    rows: int
    files: list[str]  # relative to the data root


@dataclass
class Manifest:
    version: int
    created_at: str
    partitions: dict[str, Entry] = field(default_factory=dict)  # "2024/TMAX" -> entry
    stations: dict | None = None  # {"etag": ..., "path": ...}
    # What this version changed, per partition it took in or held back: {"kind", "inserts", ...}. None in
    # manifests written before this was recorded.
    changes: dict[str, dict] | None = None
    audit: str | None = None  # the audit rows file, relative to the data root (None: nothing was audited)

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, sort_keys=True, default=str)

    @classmethod
    def from_json(cls, text: str) -> Manifest:
        raw = json.loads(text)
        raw["partitions"] = {k: Entry(**v) for k, v in raw["partitions"].items()}
        return cls(**raw)

    def marts(self, root: Path) -> Path:
        return root / "published" / "versions" / name(self.version) / "marts.duckdb"


def published_dir(root: Path) -> Path:
    return root / "published"


def manifest_path(root: Path, version: int) -> Path:
    return published_dir(root) / "manifests" / f"{name(version)}.json"


def audit_path(root: Path, version: int) -> Path:
    return published_dir(root) / "audit" / f"{name(version)}.parquet"


def current_version(root: Path) -> int | None:
    pointer = published_dir(root) / "CURRENT"
    if not pointer.exists():
        return None
    return int(pointer.read_text().strip().lstrip("v"))


def current(root: Path) -> Manifest | None:
    version = current_version(root)
    return load(root, version) if version is not None else None


def load(root: Path, version: int) -> Manifest:
    return Manifest.from_json(manifest_path(root, version).read_text())


def write_manifest(root: Path, manifest: Manifest) -> Path:
    path = manifest_path(root, manifest.version)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(manifest.to_json())
    tmp.rename(path)
    return path


def set_current(root: Path, version: int) -> None:
    """The commit point: one atomic rename replaces the pointer, so readers see the old version or the new
    one, never neither."""
    pointer = published_dir(root) / "CURRENT"
    tmp = pointer.with_name("CURRENT.tmp")
    tmp.write_text(name(version) + "\n")
    with open(tmp) as handle:
        os.fsync(handle.fileno())
    os.replace(tmp, pointer)
