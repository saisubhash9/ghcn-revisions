# ghcn-revisions: design

Revision 1, 2026-12-05. Scoped from two independent proposals (GPT 6.2 Sol via Codex, Grok 4.7 via Cursor) and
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
