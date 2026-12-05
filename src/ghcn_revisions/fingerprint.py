"""A logical fingerprint of a partition's rows, to tell a real change from a mere renaming (G2).

NOAA republishes every partition daily under new file names, and row groups can move between files without
any value changing, so file bytes and ETags say nothing. Instead, each row is encoded unambiguously, hashed
with MD5, and the hashes are summed. The sum does not depend on row order or file boundaries, and MD5 is a
fixed standard, so the fingerprint stays comparable across DuckDB upgrades (DuckDB's own hash() may change
between versions).

Year and element are not in the rows: a fingerprint is only ever compared with the same partition's.
Duplicate rows would add up; the contract rejects duplicate keys before we get here.
"""

from __future__ import annotations

from pathlib import Path

import duckdb

# v2 (2026-12-05): length-prefixed fields. v1 joined trimmed fields with '|' and a '~' placeholder, so a value
# containing '|' or '~', or differing only in trailing spaces, could hash the same as another (Grok review).
ALGORITHM = "md5sum-v2"
_COLUMNS = ("ID", "DATE", "DATA_VALUE::VARCHAR", "M_FLAG", "Q_FLAG", "S_FLAG", "OBS_TIME")


def _field(column: str) -> str:
    """'<length>:<value>', or '-' for NULL and the empty string (the one equivalence we want). A length
    prefix makes the encoding unambiguous whatever characters a value contains."""
    value = f"nullif({column}, '')"
    return f"coalesce(length({value})::VARCHAR || ':' || {value}, '-')"


_ROW = "concat(" + ", '|', ".join(_field(c) for c in _COLUMNS) + ")"


def algorithm(fingerprint_value: str) -> str:
    return fingerprint_value.split(":", 1)[0]


def fingerprint(con: duckdb.DuckDBPyConnection, files: list[Path]) -> str:
    rows, low, high = con.execute(
        f"""SELECT count(*), sum(md5_number_lower({_ROW})), sum(md5_number_upper({_ROW}))
              FROM read_parquet(?)""",
        [[str(f) for f in files]],
    ).fetchone()
    return f"{ALGORITHM}:{rows}:{low or 0:x}:{high or 0:x}"
