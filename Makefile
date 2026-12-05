# make sync    install the pinned environment (Python 3.13 via uv)
# make check   lint, format check and tests on the working folder
# make ci      the same checks on a fresh clone of what is committed: run it before git push
# make airflow-test  run the Airflow DAG end to end against a fake NOAA (installs Airflow in .airflow-venv)
# make airflow-ui    Airflow's UI with the DAG, on the real data directory (an alternative to launchd)
# make bench     the backfill benchmark on real NOAA data (downloads about 1.6 GB, writes results/)
# make demo      the pipeline offline on a bundled real sample, four scripted nights; must reproduce results/demo.json
# make demo-serve  the same, then the API and chart on http://127.0.0.1:8000
# make report    the revision report from this machine's nightly captures, into results/revisions.json
# make readme    render results/*.json into the README's results section

.PHONY: sync lint format test check ci airflow-env airflow-test airflow-ui bench demo demo-serve report readme

sync:
	uv sync --locked

lint:
	uv run ruff check
	uv run ruff format --check

format:
	uv run ruff format
	uv run ruff check --fix

test:
	uv run pytest

check: lint test

ci:
	scripts/check-committed.sh

AIRFLOW_VENV ?= .airflow-venv

airflow-env:
	uv venv --quiet --allow-existing --python 3.13 $(AIRFLOW_VENV)
	VIRTUAL_ENV=$(AIRFLOW_VENV) uv pip install --quiet -r airflow/requirements.txt

airflow-test: airflow-env
	GHCN_AIRFLOW=$(CURDIR)/$(AIRFLOW_VENV)/bin/airflow uv run pytest tests/test_airflow.py

airflow-ui: airflow-env
	AIRFLOW_HOME=$(HOME)/airflow-ghcn AIRFLOW__CORE__DAGS_FOLDER=$(CURDIR)/airflow/dags \
	AIRFLOW__CORE__LOAD_EXAMPLES=False GHCN_BIN="uv run --project $(CURDIR) ghcn" \
	$(AIRFLOW_VENV)/bin/airflow standalone

bench:
	uv run python bench/backfill.py

demo:
	uv run python demo/run.py

demo-serve:
	uv run python demo/run.py --serve

report:
	uv run ghcn report --out results/revisions.json

readme:
	uv run python bench/readme.py
