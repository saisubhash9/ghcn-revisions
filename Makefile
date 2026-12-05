# make sync    install the pinned environment (Python 3.13 via uv)
# make check   lint, format check and tests on the working folder
# make ci      the same checks on a fresh clone of what is committed: run it before git push

.PHONY: sync lint format test check ci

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
