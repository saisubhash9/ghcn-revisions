# make sync    install the pinned environment (Python 3.13 via uv)
# make check   lint, format check and tests, exactly what CI runs

.PHONY: sync lint format test check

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
