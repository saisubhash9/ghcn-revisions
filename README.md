# ghcn-revisions

[![ci](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml/badge.svg)](https://github.com/saisubhash9/ghcn-revisions/actions/workflows/ci.yml)

NOAA republishes all of GHCN-Daily, its global archive of daily weather observations, every day. Every historical
year gets new file names, some old values are quietly corrected or withdrawn, and there is no change feed. This
pipeline ingests daily max/min temperature and precipitation for every station from 2016 on, straight from NOAA's
public S3 bucket. It never reads a partition while NOAA is halfway through rewriting it, and it tells a real
correction from a mere renaming. Inserts, updates and withdrawals are applied with an audit row each, and new
versions are published atomically, so the API and the chart always read one consistent snapshot.

**Status: phase 0 of 4 (setup).** The results section will hold measured numbers once the runs that produce them
exist. Nothing is claimed before that. Design: [docs/DESIGN.md](docs/DESIGN.md).

| Phase | What | State |
|---|---|---|
| 0 | Repo, pinned Python 3.13 environment, CI, tool spike (dbt-duckdb on DuckDB 2.0) | done |
| 1 | Ingest one partition safely: pin one generation, reject torn reads; start the daily capture | next |
| 2 | Logical-hash change detection, keyed diff with an audit log, atomic versioned publish, dbt tests | planned |
| 3 | Full backfill (2016 on × 3 elements), resumable; Airflow 3 DAG over the partitions | planned |
| 4 | FastAPI + chart, revision report from real captures, results-first README | planned |

**Stack:** Python 3.13, DuckDB, Parquet, boto3 (anonymous S3), dbt, Airflow 3, FastAPI, pytest, GitHub Actions.

## Run it

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 for this project if needed).

```sh
make sync     # install the pinned environment
make check    # lint, format check and tests, exactly what CI runs
uv run ghcn partitions --years 2024-2026
```

## Data

[GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily)
from NOAA's National Centers for Environmental Information, read from the
[NOAA GHCN dataset on the AWS Open Data Registry](https://registry.opendata.aws/noaa-ghcn/)
(`s3://noaa-ghcn-pds`, no account needed). Citation: Menne, M.J., I. Durre, R.S. Vose, B.E. Gleason and
T.G. Houston, 2012: An Overview of the Global Historical Climatology Network-Daily Database. *Journal of
Atmospheric and Oceanic Technology*, 29, 897–910.

This project is about data engineering, not climate science. It makes no claims about temperature trends.
