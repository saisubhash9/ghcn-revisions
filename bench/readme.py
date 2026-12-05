# ruff: noqa: E501  (long lines are the README text itself)
"""Renders results/*.json into the README between its results markers (`make readme`).

Every number in that section comes from a committed results file, with the machine and versions it ran on,
so the README can't drift from what was measured.
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
README = ROOT / "README.md"
START, END = "<!-- results:start (make readme) -->", "<!-- results:end -->"


def newest(pattern: str) -> Path | None:
    """By when it ran (started_at inside the file), not by file name: names also carry the machine."""
    files = list((ROOT / "results").glob(pattern))
    return max(files, key=lambda f: json.loads(f.read_text()).get("started_at") or "") if files else None


def latest(pattern: str) -> dict | None:
    path = newest(pattern)
    return json.loads(path.read_text()) if path else None


def gb(n: int) -> str:
    return f"{n / 1e9:.2f} GB" if n >= 1e9 else f"{n / 1e6:.0f} MB"


def render() -> str:
    lines = []
    backfill = latest("backfill-*.json")
    if backfill:
        c, r, m = backfill["clean"], backfill["resumed"], backfill["machine"]
        capture, publish = c["steps"][0], c["steps"][1]
        lines += [
            f"**Backfill** ({m['cpu']}, {m['memory_gb']} GB, {backfill['started_at'][:10]}, "
            f"`{Path(backfill_file('backfill-*.json')).name}`):",
            "",
            "| Measure | Result |",
            "|---|---|",
            f"| Rows captured and published, 2016 to now × TMAX/TMIN/PRCP | **{c['rows']:,}** in {c['partitions']} "
            f"partitions ({gb(c['downloaded_bytes'])} of Parquet) |",
            f"| Time, empty directory to published version | **{c['seconds']:.0f} s** (capture {capture['seconds']:.0f} s, "
            f"publish with all dbt checks {publish['seconds']:.0f} s) |",
            f"| Peak memory (largest process) | capture {capture['peak_gb']} GB, publish {publish['peak_gb']} GB "
            "(DuckDB capped at 6 GB) |",
            f"| Killed (SIGKILL) after {r['killed_after_partitions']} of {c['partitions']} partitions, then rerun | "
            f"rerun skipped the {r['rerun_skipped']} finished partitions and downloaded only the other "
            f"{r['rerun_downloaded']}; **{r['fingerprints_equal_to_clean_run']}/{r['same_generation_as_clean_run']}** "
            "fingerprints equal to the uninterrupted run |",
            f"| Next night, NOAA changed nothing | **{backfill['idle_nightly']['seconds']} s**, no new version |",
            "",
        ]
    latency = latest("api-latency-*.json")
    if latency:
        one, four = latency["one_client"], latency["four_clients"]
        lines += [
            f"**API** (`{Path(backfill_file('api-latency-*.json')).name}`): the full daily series of a station "
            f"since 2016 (median {latency['days_per_series_median']:,.0f} days), read from views over all "
            f"{latency['rows_in_version']:,} rows: p50 {one['p50_ms']:.0f} ms, **p95 {one['p95_ms']:.0f} ms** for "
            f"one client; p95 {four['p95_ms']:.0f} ms with four clients at once ({one['requests']} stations).",
            "",
        ]
    revisions = latest("revisions.json")
    if revisions and revisions["nights"] >= 2:
        a = revisions["audit"]
        lines += [
            f"**How often NOAA really changes the data** ({revisions['nights']} nights, "
            f"{revisions['first_night']} to {revisions['last_night']}, `results/revisions.json`): NOAA republished "
            f"a partition {revisions['republished']:,} times; **{revisions['changed']:,} of those changed any row** "
            f"and {revisions['renamed']:,} were renames that changed nothing. The audit holds {a['inserts']:,} "
            f"inserted readings, {a['value_corrections']:,} corrected values, {a['flag_only_changes']:,} "
            f"flag-only changes and {a['withdrawals']:,} withdrawals at {a['stations']:,} stations, "
            f"{a['in_past_years']:,} of them to readings from past years; {revisions['held_back']} partitions "
            "were held back.",
            "",
        ]
    else:
        lines += [
            "**How often NOAA really changes the data:** measured by the nightly job (`scripts/install-capture.sh`). "
            "This fills in from `results/revisions.json` (`make report && make readme`) once it has run for a while.",
            "",
        ]
    demo = latest("demo.json")
    if demo:
        s = demo["sample"]
        lines += [
            f"**Offline demo** (`make demo`, `results/demo.json`, also run in CI): {s['rows']:,} real readings "
            f"of {s['stations']} stations replayed through four nights. A rename publishes nothing, four scripted "
            "revisions produce exactly four audit rows in a new version, and a partial publish is held back "
            "while readers stay on the previous version. CI fails if a checkout does not reproduce the file "
            "exactly.",
        ]
    return "\n".join(lines)


def backfill_file(pattern: str) -> str:
    return str(newest(pattern))


def main() -> None:
    text = README.read_text()
    before, rest = text.split(START, 1)
    _, after = rest.split(END, 1)
    README.write_text(f"{before}{START}\n{render()}\n{END}{after}")
    print("README results section updated")


if __name__ == "__main__":
    main()
