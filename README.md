# ghcn-revisions

[![ci](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml/badge.svg)](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml)

NOAA republishes all of GHCN-Daily, its global archive of daily weather observations, every day. Every historical
year gets new file names, some old values are quietly corrected or withdrawn, and there is no change feed. This
pipeline ingests daily max/min temperature and precipitation for every station from 2016 on, straight from NOAA's
public S3 bucket. It never reads a partition while NOAA is halfway through rewriting it, and it tells a real
correction from a mere renaming. Inserts, updates and withdrawals are applied with an audit row each, and new
versions are published atomically, so the API and the chart always read one consistent snapshot.

**Status: phase 2 of 4 done.** The pipeline captures every partition safely, publishes versioned snapshots with an
audit of every inserted, corrected and withdrawn reading, and checks them with dbt before they go live. A nightly
run on the author's Mac is measuring how often NOAA really changes history; the results will appear here once
those runs exist. Design: [docs/DESIGN.md](docs/DESIGN.md).

| Phase | What | State |
|---|---|---|
| 0 | Repo, pinned Python 3.13 environment, CI, tool spike (dbt-duckdb on DuckDB 2.0) | done |
| 1 | Capture every partition safely: pin one generation, reject torn reads, contract, fingerprint; daily schedule | done |
| 2 | Keyed diff with an audit log (inserts, updates, withdrawals), atomic versioned publish, dbt tests | done |
| 3 | Backfill benchmark, resumable runs, Airflow 3 DAG over the partitions | next |
| 4 | FastAPI + chart, revision report from real captures, results-first README | planned |

**Stack:** Python 3.13, DuckDB, Parquet, boto3 (anonymous S3), dbt, Airflow 3, FastAPI, pytest, GitHub Actions.

## Run it

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 for this project if needed).

```sh
make sync                 # install the pinned environment
make check                # lint, format check and tests on the working folder
make ci                   # the same checks on a fresh clone of what is committed (run before git push)
uv run ghcn capture       # check all 33 partitions; the first run downloads about 800 MB to ~/ghcn-data
uv run ghcn publish       # diff, audit, build and check with dbt, then publish a new version if anything changed
uv run ghcn changes       # the revision report: what each published version inserted, corrected or withdrew
uv run ghcn status        # what the captures have recorded, and the live version
scripts/install-capture.sh  # macOS: run `ghcn nightly` (capture, then publish) at 22:15 (launchd)
```

`GHCN_LIVE=1 uv run pytest tests/test_live.py` checks the data contract against NOAA's live bucket.

## What phase 1 guarantees, and the test that proves it

| Guarantee | Test |
|---|---|
| A listing that mixes two NOAA generations, misses a part, or is still being uploaded is rejected before any read | `test_torn_reads.py` |
| A file deleted, replaced (even at the same size) or truncated during the read is rejected | `test_torn_reads.py` |
| A file added while we download is rejected (the inventory is checked again after) | `test_torn_reads.py` |
| A failed attempt leaves nothing on disk; a retry after NOAA finishes succeeds | `test_torn_reads.py` |
| Schema drift, duplicate keys, foreign dates, unknown flags and corrupt files reject the partition | `test_contract.py` |
| The fingerprint ignores file names, order and splits, and catches any value or flag change | `test_fingerprint.py` |
| New, unchanged, renamed and changed generations are told apart; only new and changed copies are kept | `test_capture.py` |
| A file changed under the same UUID is noticed; a run killed mid-publish recovers without trusting a stale copy | `test_capture.py` |

## What phase 2 guarantees, and the test that proves it

| Guarantee | Test |
|---|---|
| Every insert, value correction, flag-only correction and withdrawal is audited once, with old and new values | `test_diff.py`, `test_publish.py` |
| Publishing again, or after a mere renaming, creates no version | `test_publish.py` |
| A partition that would withdraw more than 1% of its rows is held back, not published | `test_publish.py` |
| A crash before the swap leaves readers on the old version and the audit clean; a crash after it is recorded | `test_publish.py` |
| Files a published version reads are never modified, renamed or deleted, even if NOAA rewrites a UUID | `test_publish.py`, `test_capture.py` |
| A broken station list never blocks new observations | `test_publish.py` |
| A failing dbt data test (for example 999.9 °C with a blank QC flag) blocks the version | `test_publish.py` |
| The fixed-width station list parses to the right places (Atlanta, Sydney, Vostok) and rejects broken lines | `test_stations.py` |

First real run (2026-12-05, Apple M2 Max), `ghcn nightly` from an empty data directory: 216,945,703 observations
in 33 partitions plus 133,041 stations captured and published, all 19 dbt checks passing, in 79 s (DuckDB capped
at 6 GB). A night when NOAA changed nothing takes 2.7 s and publishes nothing.

## Data

[GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily)
from NOAA's National Centers for Environmental Information, read from the
[NOAA GHCN dataset on the AWS Open Data Registry](https://registry.opendata.aws/noaa-ghcn/)
(`s3://noaa-ghcn-pds`, no account needed). Citation: Menne, M.J., I. Durre, R.S. Vose, B.E. Gleason and
T.G. Houston, 2012: An Overview of the Global Historical Climatology Network-Daily Database. *Journal of
Atmospheric and Oceanic Technology*, 29, 897–910.

This project is about data engineering, not climate science. It makes no claims about temperature trends.
