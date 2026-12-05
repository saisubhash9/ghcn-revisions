#!/usr/bin/env bash
# Runs CI's checks on exactly what is committed (HEAD), in a fresh clone. `make check` runs on the working
# folder, where untracked or uncommitted files can make a broken commit look fine. Run this before pushing.
set -euo pipefail
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git clone --quiet . "$tmp/repo"
cd "$tmp/repo"

uv sync --locked --quiet
uv run ruff check
uv run ruff format --check
uv run pytest
uv run python demo/run.py  # must reproduce the committed results/demo.json
echo "HEAD $(git rev-parse --short HEAD) passes CI's checks on a clean checkout"
