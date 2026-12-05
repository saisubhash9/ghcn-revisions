# ghcn-revisions

[![ci](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml/badge.svg)](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml)

NOAA republishes all of GHCN-Daily, its global archive of daily weather observations, every day. Every
historical year gets new file names, some old values are quietly corrected or withdrawn, and there is no change
feed. This pipeline ingests daily max/min temperature and precipitation for every station from 2016 on, straight
from NOAA's public S3 bucket. It never reads a partition while NOAA is halfway through rewriting it, and it tells
a real correction from a mere renaming. Every inserted, corrected and withdrawn reading gets an audit row, and new
versions are published atomically: the API and the chart always read one whole version, even mid-publish or
after a crash.

![The chart page: Atlanta's daily temperature and precipitation since 2016, what NOAA changed for the station, and the published versions](docs/chart.png)

*The chart page on the offline demo (`make demo-serve`). Version 2 corrected one of Atlanta's readings, and the
audit shows the old and new value.*

## Results

<!-- results:start (make readme) -->
**Backfill** (Apple M2 Max, 32 GB, 2026-12-05, `backfill-20261205-apple-m2-max.json`):

| Measure | Result |
|---|---|
| Rows captured and published, 2016 to now × TMAX/TMIN/PRCP | **216,945,703** in 33 partitions (777 MB of Parquet) |
| Time, empty directory to published version | **77 s** (capture 50 s, publish with all dbt checks 27 s) |
| Peak memory (largest process) | capture 1.24 GB, publish 7.27 GB (DuckDB capped at 6 GB) |
| Killed (SIGKILL) after 16 of 33 partitions, then rerun | rerun skipped the 16 finished partitions and downloaded only the other 17; **33/33** fingerprints equal to the uninterrupted run |
| Next night, NOAA changed nothing | **2.5 s**, no new version |

**API** (`api-latency-20261205-apple-m2-max.json`): the full daily series of a station since 2016 (median 3,962 days), read from views over all 216,945,703 rows: p50 181 ms, **p95 195 ms** for one client; p95 1269 ms with four clients at once (100 stations).

**How often NOAA really changes the data:** measured by the nightly job (`scripts/install-capture.sh`). This fills in from `results/revisions.json` (`make report && make readme`) once it has run for a while.

**Offline demo** (`make demo`, `results/demo.json`, also run in CI): 90,993 real readings of 8 stations replayed through four nights. A rename publishes nothing, four scripted revisions produce exactly four audit rows in a new version, and a partial publish is held back while readers stay on the previous version. CI fails if a checkout does not reproduce the file exactly.
<!-- results:end -->

## How it works

```
NOAA s3://noaa-ghcn-pds (anonymous)       one partition = one year × one element, e.g. 2024/TMAX (~4–11M rows)
  │ capture: list → pin ONE generation (one UUID, parts 0..n-1, settled 10 min)
  │          → GET each file with If-Match on its listed ETag, check the size → list again: same inventory?
  │          → data contract → logical fingerprint (order- and file-split-independent)
  │            same fingerprint as last time: "renamed", nothing kept     different: keep a verified snapshot
  ▼
snapshots/<year>/<element>/<uuid>-<digest>/   content-addressed, never modified, renamed or deleted
  │ publish: keyed diff (FULL OUTER JOIN, IS DISTINCT FROM) → audit rows, one transaction, version "pending"
  │          a partition that withdraws > max(100, 1%) of its rows is held back for a human
  │          → manifest → dbt builds the version's marts and runs 19 data checks (a failure rolls back)
  │          → os.replace(CURRENT): the commit point → "published"
  ▼
published/CURRENT → manifests/vN.json → versions/vN/marts.duckdb, audit/vN.parquet
  │
  ├─ FastAPI: every request pins one version (or ?at=vN for a page's several requests)
  └─ chart page: a station's daily series, NOAA-flagged readings, and what NOAA changed for it

Scheduling: `ghcn nightly` (capture + publish) from launchd, or the Airflow 3 DAG: one mapped capture per
partition, retried on its own, then publish (trigger rule all_done).
```

## What it guarantees, and the test that proves it

| Guarantee | Proven by |
|---|---|
| A listing that mixes two NOAA generations, misses a part, or is still being uploaded is never read | `test_torn_reads.py` |
| A file deleted, replaced (even at the same size) or truncated during the read is rejected; nothing is written | `test_torn_reads.py` |
| A renamed generation with identical rows changes nothing and publishes no version | `test_capture.py`, `test_publish.py` |
| Every insert, value correction, flag-only change and withdrawal is audited once, with old and new values | `test_diff.py`, `test_publish.py` |
| A partition that would withdraw more than 1% of its rows (a likely partial publish) is held back | `test_publish.py` |
| A failing dbt data test (for example 999.9 °C with a blank QC flag) blocks the version | `test_publish.py` |
| **A real `ghcn nightly` process killed with SIGKILL at any of 8 crash points, or killed again while recovering, reaches on the next run exactly the state an uninterrupted run reaches** | `test_kill.py` |
| A killed run's dbt child keeps the writer lock until it exits, so no run starts under a build still writing | `test_kill.py` |
| The API serves one whole version per request while the next is published, after a crashed publish, and after old versions are pruned | `test_api.py` |
| Under Airflow, one partition that breaks the data contract fails alone; the others are captured and published | `test_airflow.py` (CI job `airflow`) |
| A checkout reproduces the committed demo results exactly | `make demo` (CI) |

Every defense was also checked by breaking it on purpose and watching its test fail (see
[docs/DESIGN.md](docs/DESIGN.md)).

## Run it

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 for the project).

```sh
make sync          # the pinned environment
make demo          # offline: a real 8-station sample through four nights; must reproduce results/demo.json
make demo-serve    # the same, then the API and chart page on http://127.0.0.1:8000
make check         # lint, format check and the 103 tests, including the crash matrix
make ci            # the same checks on a fresh clone of what is committed: run before pushing
```

On the real data (the first capture downloads about 780 MB to `~/ghcn-data`):

```sh
uv run ghcn nightly        # capture every partition, then publish a new version if anything changed
uv run ghcn serve          # the API and chart page on http://127.0.0.1:8000
uv run ghcn changes        # what each published version inserted, corrected or withdrew
uv run ghcn report         # how often NOAA really changed the data, night by night
uv run ghcn status         # the latest check of every partition, and the live version
scripts/install-capture.sh # macOS: run `ghcn nightly` at 22:15 every day (launchd)
make airflow-ui            # or: the same pipeline as an Airflow 3 DAG, with Airflow's UI
make bench                 # the backfill benchmark (downloads about 1.6 GB) → results/
```

`GHCN_LIVE=1 uv run pytest tests/test_live.py` checks the data contract against NOAA's live bucket.

**Stack:** Python 3.13, DuckDB, Parquet, boto3 (anonymous S3), dbt (dbt-duckdb), Airflow 3, FastAPI, pytest
with moto, GitHub Actions.

## Layout

| Path | What |
|---|---|
| `src/ghcn_revisions/` | the pipeline: `generation.py` (pinning and torn-read defenses), `capture.py`, `fingerprint.py`, `contract.py`, `diff.py`, `publish.py`, `marts.py` (dbt), `api.py`, `cli.py` |
| `src/ghcn_revisions/dbt_project/` | the marts and the 19 data checks that gate every version |
| `airflow/dags/ghcn_nightly.py` | the Airflow 3 DAG (its own pinned environment: `airflow/requirements.txt`) |
| `tests/` | unit, crash, API and Airflow tests against a fake NOAA (moto) |
| `bench/`, `results/` | benchmarks and their committed results |
| `demo/` | the offline demo and its bundled real sample |
| `docs/DESIGN.md` | the design, the decisions, and what each review found |

## Data

[GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily)
from NOAA's National Centers for Environmental Information, read from the
[NOAA GHCN dataset on the AWS Open Data Registry](https://registry.opendata.aws/noaa-ghcn/)
(`s3://noaa-ghcn-pds`, no account needed). The demo sample in `demo/sample/` is an unmodified slice of it.
Citation: Menne, M.J., I. Durre, R.S. Vose, B.E. Gleason and T.G. Houston, 2012: An Overview of the Global
Historical Climatology Network-Daily Database. *Journal of Atmospheric and Oceanic Technology*, 29, 897–910.

This project is about data engineering, not climate science. It makes no claims about temperature trends.
