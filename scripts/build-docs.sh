#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p docs/reference
find docs/reference -maxdepth 1 -type f \
  \( -name '*.qmd' -o -name '_sidebar.yml' \) \
  -delete

uv run --extra docs python -c "import db2pq; print(f'Using db2pq from {db2pq.__file__}')"
uv run --extra docs quartodoc build --config docs/_quarto.yml
# Examples include live WRDS queries, table replacements and file removals.
uv run --extra docs quarto render docs --no-execute
