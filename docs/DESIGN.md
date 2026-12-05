# ghcn-revisions: design

Revision 2, 2026-12-05 (phases 1–4 built; sections 6–9 describe what was built). Scoped from two independent proposals (GPT 6.2 Sol via Codex, Grok 4.7 via Cursor) and
checked against the live bucket and a real Parquet file.

## 1. The source, as it actually behaves (verified 2026-12-05)

- `s3://noaa-ghcn-pds/parquet/by_year/YEAR=<y>/ELEMENT=<e>/<uuid>_<n>.snappy.parquet`. One **partition** is one year of
  one element. TMAX for a year is 7–12 files of ~1.7 MB, ~500,000 rows each, in date order.
- **Every partition is rewritten every day** under a new UUID, including decades-old years; the previous generation's
  files are deleted. Most rewrites change nothing; some correct or withdraw old values. There is no change feed.
- **Schema:** `ID` (station), `DATE` (YYYYMMDD string), `DATA_VALUE` (int64), `M_FLAG`, `Q_FLAG`, `S_FLAG`, `OBS_TIME`.
  **There is no year or element column**: they exist only in the path.
- Values are in tenths (°C for TMAX/TMIN, mm for PRCP). A blank `Q_FLAG` means the value **passed** NOAA's quality
  checks (99.93% of rows in a sampled 2026 PRCP file). `M_FLAG = 'T'` with value 0 is trace precipitation, not missing.
  The legacy `-9999` missing marker did not appear in the sample (0 of 500,000 rows); it is tested for, not assumed.
- `ghcnd-stations.txt` (station metadata) is fixed-width text. The bucket's status file still describes a 2021
  outage although the data is current, so it is never used as a health signal.

## 2. Guarantees

| # | Guarantee |
|---|---|
| G1 | **No torn reads.** A partition is ingested from exactly one NOAA generation (one UUID), or not at all. |
| G2 | **Renaming is a no-op.** A new generation whose rows are identical changes 0 rows and writes 0 audit rows. |
| G3 | **Exact change application.** Inserts, updates (including flag-only changes) and withdrawals are all applied, each with an audit row. A missing or rejected partition never turns into deletes. |
| G4 | **Atomic publish, consistent reads.** Readers see either the previous version or the new one, never a mix, including while a refresh runs or after it crashes. |
| G5 | **Data contract.** Units, flags and key uniqueness are enforced by tests; a duplicate key in one snapshot fails that partition. |

## 3. Architecture

The plan, as first drawn. What was built differs in detail (sections 6–9): published versions are manifests over
content-addressed snapshots rather than copied directories, and `CURRENT` is the pointer that is swapped.

```
NOAA S3 (anonymous) ── list → pin one UUID → download those keys (If-Match ETag) → re-list → same inventory?
        │                                                                       └─ no: abort, write nothing, retry later
        ▼
data/staging/<year>/<element>/<uuid>/          immutable copy of one generation
        │  logical hash over normalized rows (not file bytes: row groups can move without any value changing)
        │  equal to the published hash → done (G2)
        ▼  different → keyed diff on (ID, DATE, ELEMENT) in DuckDB → audit rows (G3)
data/published/v<N>/  + data/manifest.json     new version directory, then one atomic rename of the manifest (G4)
        │
        ├─ dbt (DuckDB): clean station-day mart, monthly rollup, contract tests (G5)
        └─ FastAPI + chart page: each request pins one manifest version
State: a DuckDB file owned by the single writer (partition hashes, version history, audit log).
Orchestration: everything is a `ghcn` CLI command; launchd (phase 1) and then an Airflow 3 DAG (phase 3) call it.
```

## 4. Decisions

| Area | Choice | Rejected, and why |
|---|---|---|
| Compute | DuckDB 2.0.1 | Spark: startup exceeds the work at 12–22 MB per partition. Polars: a second engine for no gain |
| Published storage | Immutable Parquet versions + atomic manifest swap | One DuckDB file for everything: DuckDB cannot serve reader processes while another process writes. Iceberg/Delta: would hide the commit this project exists to show |
| Transform and quality | dbt-duckdb (spike passed on DuckDB 2.0.1, phase 0) | Great Expectations: a second test framework. dbt snapshots as the audit log: the audit needs withdrawals and flag-only changes |
| Orchestration | Airflow 3.4 (LocalExecutor, dynamic task mapping), thin over the CLI | Dagster/Prefect: little demand in target postings. Fallback if the DAG slips: the CLI on launchd |
| Cloud | Anonymous S3 reads only | Terraform, Glue, Athena, warehouse trials: cost, and not needed to show the hard part |
| Python | 3.13 via uv | 3.15 (Homebrew default): Airflow 3.4 excludes it |

## 5. Out of scope

Climate science (no averages, trends or "warming" claims), other elements, years before 2016 (the year list is a
parameter), CSV ingest, maps, accounts, Spark, Kafka, Kubernetes, Iceberg, cloud warehouses.

## 6. Phase 1 as built (2026-12-05)

**Pinning a generation (G1)** — `generation.py`. Three independent layers, each proven necessary by a test that
fails when that layer is removed:
1. `pin` lists the prefix and requires one UUID, parts `0..n-1` with no gaps, and **no file newer than 10
   minutes**.
   - The age rule covers an upload still in progress after NOAA deleted the old generation. Parts `0..k` of the
     new one would otherwise look complete.
   - A settling generation is retried after exactly the time it has left.
   - An empty listing for a partition seen before is treated as mid-rewrite (retried), not as missing.
2. Every file is read with `If-Match` on the ETag we listed, and its length must equal the listed size. A file
   replaced or deleted after the listing fails here (`412` / `404`).
3. After the downloads, the prefix is listed again and must match the pinned inventory exactly.

   Without layer 2, a same-size replacement is still caught here, so the layers overlap on purpose.

Downloads go to a temporary directory and become visible only through one `rename` after validation. A failed
attempt leaves nothing behind, and leftovers of a killed run are deleted at the next start.
- **Snapshot folders are content-addressed:** `<uuid>-<fingerprint digest>`, so a folder is never modified,
  renamed or deleted once written. If NOAA ever rewrote files without a new UUID, the new content would get its
  own folder (a phase 2 review finding; it first replaced the folder, which a published version still read).
- **A folder that already exists** under that name is the identical copy left by a run killed after its rename,
  and is kept.

**Fingerprint (G2)** — `fingerprint.py`, algorithm `md5sum-v2`. Each field is encoded as `<length>:<value>` (NULL
and the empty string as `-`), each row is MD5-hashed, and the two 64-bit halves are summed:
- independent of row order and file boundaries;
- stable across DuckDB versions (MD5, not DuckDB's internal hash);
- unambiguous whatever characters a value contains.

A stored fingerprint from another algorithm is never compared: that check becomes a new baseline.

**Nothing is downloaded only when every file is exactly as before**: same UUID, names, ETags and sizes (an
inventory digest), not merely the same UUID.

**Contract (G5)** — `contract.py`, frozen from the live schema and NOAA's readme:
- the exact column names and types;
- no duplicate `(ID, DATE)`, no nulls in the required columns, every date inside the partition's year;
- measurement and quality flags only from NOAA's documented lists.

Unknown source flags and the legacy `-9999` value are counted, not rejected.

**Each check is recorded** in `state.duckdb` as `baseline`, `same_generation`, `renamed` (new UUID, same
fingerprint, copy discarded), `changed` (copy kept for phase 2's diff), `torn` (retried, then left for the next
run), `missing`, `rejected` or `error`.
- One bad partition never stops the run; a file lock allows one writer at a time.
- `ghcn capture` exits 1 if a partition was rejected or errored, or if nothing at all was captured.
- `ghcn status` opens the database read-only and says so if a capture holds it.

**Schedule.** `scripts/install-capture.sh` installs `ghcn` as a uv tool and a launchd job at 22:15 local, after
NOAA's rewrite, and starts one run immediately.
- It refuses a data folder under `~/Desktop`, `~/Documents` or `~/Downloads`, which macOS blocks for background
  jobs.
- The data lives in `~/ghcn-data`.

**Review (2026-12-05).** Cursor's Composer 2.5 and Grok 4.7 reviewed phase 1. Fixed, each with a test that fails
without the fix:
- crash recovery when a copy already exists;
- generations still being uploaded;
- same-UUID file changes;
- empty listings during a rewrite;
- the ambiguous v1 row encoding;
- exit codes;
- `status` during a capture;
- the install script.

Rejected: failing the run on any single torn partition, because a torn read is transient and retried the next
night.

**First capture, 2026-12-05 (Apple M2 Max):**
- 33 partitions (2016–2026 × TMAX/TMIN/PRCP), 216,945,703 rows and 777 MB, in 50 s with a 1.27 GB peak RSS;
- 0.107% of rows carry a NOAA quality flag; the newest observation is 2026-12-03;
- an immediate second run found every partition unchanged (`same_generation`) in 1.9 s;
- after the v2 upgrade, all 33 re-baselined, each existing copy verified and kept, in 2 min 13 s (one-time).

**Found while building:**
- NOAA uses **one generation UUID per year across all elements** (2016's PRCP, TMAX and TMIN share one), so it
  republishes a whole year at once.
- Files hold about 500,000 rows each, in date order.

## 7. Phase 2 as built (2026-12-05)

**A published version is a manifest, not a copy.**
- `published/manifests/v<N>.json` names the verified snapshot each partition uses, plus the parsed station list.
- `published/versions/v<N>/marts.duckdb` holds dbt's views over exactly those files.
- `published/CURRENT` names the live version, and one atomic rename replaces it.
- Readers resolve `CURRENT` once and use only that manifest's files. Snapshots and manifests are never modified,
  so a reader sees one whole version even while the next one is published (G4).

**Publishing** (`publish.py`), with the audit kept consistent with what readers see:
1. **Recover.** A version left `pending` by a killed run is marked published if `CURRENT` already names it,
   and rolled back otherwise (its audit rows removed).
2. **Find the work.** Collect the partitions whose newest kept snapshot has a different fingerprint from the
   published one. If there are none, and the station list is unchanged, no version is created: publishing again is
   a no-op.
3. **Audit, in one transaction.** Write a `pending` version row, the diff of every changed partition into
   `changes`, and one `publishes` row each.
   - The diff is a full outer join on `(station, date)` with the fingerprint's normalization (NULL = '').
   - It records inserts, value updates, flag-only updates (same reading, different flags or observation time)
     and retractions, with old and new values.
   - A partition retracting more than max(100 rows, 1%) is **held**: not published, its hold recorded. A partial
     NOAA publish must never become mass deletes (G3). `--allow-large-retractions` publishes it once checked.
4. **Build and check.** Write the manifest, then run dbt in a child process. Any data test at severity error
   rolls the version back, and readers stay on the previous one (G5).
5. **Commit.** Replace `CURRENT`, then mark the version published and keep the marts of the last three
   versions.

A crash before step 5 leaves readers on the old version, and recovery removes the pending one. A crash after it
leaves the new version live, and recovery records that. Tests crash at both points.

**The dbt project** ships inside the package, so the installed `ghcn` command can run it from launchd.
- **Models:** `stg_observations` (raw, year and element from the partition), `stg_stations`, `obs_clean`
  (QC-passed, in °C and mm, trace kept), `station_daily` (one row per station-day) and `stations_observed` (a
  small table for station search).
- **Tests that block:**
  - unique `(station, day, element)`;
  - not-null keys;
  - accepted elements;
  - raw rows = clean + NOAA-flagged;
  - no legacy `-9999` in the clean layer;
  - a physical-range tripwire (−95…60 °C, 0…2,000 mm).
- **Warnings only:** stations missing from NOAA's list, and TMIN above TMAX.
- **Runtime:** dbt runs as a child process because dbt-duckdb keeps its connection open in-process. Its memory is
  capped at 6 GB (`GHCN_DBT_MEMORY`), and anonymous usage telemetry is off.

**Stations.** `ghcnd-stations.txt` is parsed per the readme's fixed-width layout (verified on 133,041 lines; tests
pin Atlanta, Sydney and Vostok). Elevation `-999.9` becomes NULL. A new list (a new ETag) alone makes a new
version.

**First real publish, 2026-12-05 (Apple M2 Max):**
- `v000001`: 33 partitions, 216,945,703 rows, and the station list.
- All 19 dbt checks passed over the full data, in 20.7 s end to end. Uncapped, DuckDB peaked at 15.2 GB; capped
  at 6 GB, the marts build took 22.4 s and peaked at 7.7 GB.
- **Real findings:**
  - every station in the observations is in NOAA's station list;
  - no QC-passed day has TMIN above TMAX;
  - no QC-passed value breaks the physical-range tripwire.

**Review (2026-12-05).** Composer 2.5 and Grok 4.7 reviewed phase 2, and every claim was checked against the code.
Fixed, each with a test that fails without the fix:
- **(Grok, high)** A published version read files inside a snapshot folder that phase 1's same-UUID handling
  could rename. Readers would have broken, and the next diff would have compared the folder with itself and
  recorded no changes. Fixed at the root with content-addressed snapshot folders.
- **(Grok)** `ghcn changes` counted held-back diffs in its totals.
- **(Composer)** The station path was not SQL-escaped like the partition paths.
- **(Composer)** Station lines had no length check. They are now padded if trimmed and rejected if too long.

Found while fixing: a broken station list failed the whole publish. Now the previous list is kept, observations
still publish, and a warning is reported.

Rejected after checking:
- **"Candidates can publish a stale snapshot."** The newest baseline or changed check always carries the last good
  fingerprint ("renamed" means same fingerprint), and a held diff stays held.
- **"Pruned marts break a reader pinned to an old manifest."** Marts are guaranteed for the live version and two
  before it, and readers resolve `CURRENT` per request.

**Nightly from an empty data directory:** capture (33 baselines) plus publish (`v000001`, 19/19 checks), 79 s, 8.4
GB peak, 753 MB on disk. A night when NOAA changed nothing takes 2.7 s and creates no version.

## 8. Phase 3 as built (2026-12-05)

**Real crashes, not exceptions.** Phase 2's crash tests raise an exception at a fault point, which still runs
`finally` blocks and context managers. Phase 3 kills a real process instead.
- `faults.py`: with `GHCN_KILL_AT=<point>`, the process sends itself SIGKILL at that point. There are 8 points:
  three in capture (files in staging; snapshot renamed but its check not recorded; after the first partition)
  and five in publish (after the audit transaction, after the manifest, while dbt runs, after dbt, after the
  swap).
- `fake_noaa.serve()` runs moto as a local S3 server, and `GHCN_S3_ENDPOINT_URL` points the unchanged S3 client
  at it, so a separate `ghcn` process reads the fake NOAA through the production code path.
- `tests/test_kill.py` copies the state after night 1, lets NOAA correct both partitions, kills `ghcn nightly`
  at each point (it must exit -9, so the point was reached), then reruns it. The result must equal an
  uninterrupted run: the same live partitions and files, the same audit rows, no pending version, nothing in
  staging, no `.tmp` files. Each point also pins which version ends up live and which were rolled back: a
  version that was pending is rolled back and republished as v3; one that was already live is kept.

**What the matrix found:**
- **Run IDs collided.** They were timestamps to the second, so a rerun starting in the same second as the killed
  run hit a duplicate primary key. Airflow's one-partition captures would have hit it routinely. Run IDs now
  carry microseconds.
- **An orphaned dbt.** SIGKILL kills the publisher but not its dbt child, which keeps writing that version's marts
  and dbt's results file. A rerun could have rolled the version back underneath it, or run a second dbt into the
  same results file. The writer lock's file descriptor is now passed to dbt (`pass_fds`). An `flock` belongs to
  the open file, so the lock is held until dbt exits too, and the next run exits 3 until then. The matrix alone
  did not catch the missing fix (dbt happened to finish first), so the test now checks directly that the lock is
  still held right after the kill; it fails without the fix.

**The backfill benchmark** (`bench/backfill.py`, `make bench`) runs on real NOAA data and writes
`results/backfill-<date>-<machine>.json` with the machine, software versions and the exact inputs (each
partition's generation UUID and fingerprint). It measures a clean backfill, a second backfill killed after 16
partitions and resumed, and an idle night. It refuses to write a result if any step failed, if the rerun did
not resume exactly where the kill happened, or if the two runs published different fingerprints for the same
NOAA generation. Peak memory is the largest single process (`RUSAGE_CHILDREN`), the dbt child included.

Measured 2026-12-05 on an Apple M2 Max (32 GB): 216,945,703 rows in 33 partitions (777 MB) from an empty
directory to a published version in 77 s (capture 50 s at 1.24 GB peak, publish with all dbt checks 27 s at
7.27 GB). Killed after 16 partitions, the rerun skipped those 16, downloaded the other 17, and all 33
fingerprints equal the uninterrupted run's. A night when NOAA changed nothing: 2.5 s.

**Airflow 3** (`airflow/dags/ghcn_nightly.py`). The DAG is thin: every task runs the `ghcn` CLI, which owns the
work and the state, so launchd and Airflow are interchangeable.
- `plan` asks the CLI for tonight's partitions. `capture` is mapped over them, one at a time
  (`max_active_tis_per_dagrun=1`, one writer per data directory), with `--retries 1` so Airflow owns retries: a
  torn partition fails its try and is retried 20 minutes later. Exit 3 (lock taken) is retried the same way.
- `publish` runs once every capture is done, failed or not (`all_done`): one poison partition must not hold
  back the rest, and its failure still marks the DAG run failed.
- Airflow has its own environment, `airflow/requirements.txt`, compiled against Airflow 3.4.0's constraints for
  Python 3.13, because Airflow and dbt pin shared libraries differently.
- `tests/test_airflow.py` runs `airflow dags test` against the fake NOAA with one partition that breaks the
  contract. The PRCP capture fails, TMAX and TMIN succeed, publish succeeds with exactly the two good
  partitions. A separate CI job runs it (`make airflow-test`).

**Review (2026-12-05).** Composer 2.5 and Grok 4.7 reviewed phase 3. Fixed:
- **(both)** The benchmark's `partitions_downloaded_again` was misnamed: it counted the partitions the killed run
  never reached, and nothing was downloaded twice. Now `rerun_skipped` and `rerun_downloaded`, with the checks
  above, and fingerprints read from the live manifest.
- **(Grok)** At `after_swap`, a recovery that wrongly rolled back the live version and republished an identical
  one would have passed, because version numbers were not compared. Each point now pins them.
- **(Composer)** Leftover `.tmp` files are now checked.

Both reviewers confirmed the lock inheritance on Linux and macOS; Grok checked that dbt's own worker processes
are spawned and do not inherit the descriptor.

## 9. Phase 4 as built (2026-12-05)

**The read API** (`api.py`, `ghcn serve`). Every request reads one published version, whole (G4).
- A request resolves `CURRENT` once, when it arrives, and uses only that version's manifest, `marts.duckdb` and
  audit file, none of which is ever modified. Each response names its version, in the body and in the
  `X-GHCN-Version` header.
- A client making several requests pins one with `?at=vN` (the chart page does, after its first request). An
  older version is served while its marts are kept (the live one and two before it), and gets 410 after that,
  even if this process still has the pruned file open, so every client sees the same rule.
- Each version's database is opened read-only once and shared; every request takes its own cursor. Versions are
  reference-counted: one that falls out of the last three is closed when its last request finishes, never under
  a running query.
- The API never opens the writer's `state.duckdb` (one writing process per DuckDB file; a reader must never block
  a capture). What it needs is published next to each version: the manifest now records per-partition change
  counts, and `publish` exports the version's audit rows to `published/audit/vN.parquet` before writing the
  manifest. A rollback deletes it with the manifest and the marts.
- Routes: `/api/snapshot`, `/api/stations?q=`, `/api/stations/{id}/series` (QC-passed values and NOAA-flagged
  readings, from the raw layer), `/api/stations/{id}/changes`, `/api/versions`, `/api/versions/{v}/changes`.

**Proven by `tests/test_api.py`:**
- four clients query a real uvicorn server while the next version is published: every response is all v1 or all
  v2, never v1's label on v2's values;
- deterministically, a request pinned before the swap reads its version to the end, and the next gets the new one;
- a publish crashed before the swap leaves the API on the old version;
- after old marts are pruned, the API keeps serving, and a client pinned to a pruned version gets 410.

Breaking the pinning on purpose (labeling the response with whatever `CURRENT` says after the query) fails the
`?at=` test every time and the concurrent test about half the time, which is why the deterministic test exists.

**The chart page** (`web/index.html`). Plain HTML, SVG and JavaScript with no external scripts, so it also runs
offline. Daily maximum and minimum temperature with NOAA-flagged readings marked, monthly precipitation (a
separate chart: one axis each), a table view, what NOAA changed for the station, and the published versions.
Colors are a palette validated for color-vision deficiency in light and dark mode. Station names from NOAA's
file are inserted as text, never as HTML.

**The revision report** (`report.py`, `ghcn report --out results/revisions.json`). Per night, per partition, the
last outcome: not republished, renamed (new generation, identical rows) or changed. Totals of every published
version's audit: inserts, value corrections, flag-only changes, withdrawals, how many were in years before the
one the version was published in (NOAA editing history), and partitions held back.

**The offline demo** (`demo/run.py`, `make demo`). A real slice of NOAA's data, every TMAX, TMIN and PRCP reading
of 8 stations from 2016 to 2026 (90,993 rows, 0.27 MB, cut by `demo/make_sample.py`), is served by the fake NOAA,
and the real `ghcn nightly` runs four nights: a baseline; a rewrite of every file with identical rows (33
renamed, no version); four **scripted** revisions (v2 with exactly four audit rows); half of 2026/PRCP (held
back). The API is then queried. The deterministic output must equal the committed `results/demo.json`; CI runs it.

**API latency on the real data** (`bench/api_latency.py`): the full daily series of 100 stations with long
records, read from views over all 217M rows. NOAA's files are sorted by date, so each request scans the station
ID column of every file: p95 about 195 ms for one client, about 1.3 s with four at once (DuckDB at 8 threads per
API process; 4 threads gave 296 ms and 1.1 s). A per-partition copy sorted by station, content-addressed and
shared between versions, would let Parquet statistics skip all other stations; it was left out for now (about
780 MB of disk and a few seconds per changed partition).

**Review (2026-12-05).** Composer 2.5 and Grok 4.7 reviewed phase 4. Fixed, each with a test that fails without
the fix:
- **(Grok, high)** Pinning an old version with `?at=` while three newer ones were open opened it and then evicted
  and closed it at once, so the request failed. The request is now counted before eviction, and a version is
  only closed when its last request is done.
- **(Composer)** A rollback updated the database first and deleted the version's files after. Killed in between,
  it left a "ghost" manifest of a version that never went live, which the API would list. Files are now deleted
  first and the status set last, in one transaction, so a killed rollback is finished by the next recovery. A
  new crash point inside the rollback and a test that kills the recovery itself prove it.
- **(Grok)** The report kept only the last check per partition per night, so a change followed by a quiet
  recheck vanished. It now counts a night as changed if any check saw a change. It also counts a version that
  is live but not yet recorded as published (a crash right after the swap).
- **(Composer)** Lowercase station IDs, a missing live marts file (now 503), an unordered `LIMIT`, and the
  benchmark's start time. **(Grok)** `make readme` chose the newest result by file name instead of by date, and
  one sentence attributed every past-year change to withdrawals.

Checked and fine, by both: no response can mix versions; the audit export matches the published audit across
rollback, recovery and holds; SQL is parameterized; the page inserts NOAA's text as text; the demo output holds no
timestamps, UUIDs or time zones, and still reproduces after 2026.
