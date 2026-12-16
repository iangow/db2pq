# Documentation

This repository includes a Quarto + `quartodoc` documentation site under `docs/`.

## Install the docs toolchain

These notes assume `uv` as the default Python package manager, not just for
this repository.

The recommended setup is:

```bash
uv sync --extra docs
```

That keeps the local checkout of `db2pq` installed as an editable package, so
documentation builds use the code in this repository rather than the latest
release on PyPI.

The equivalent `pip` command is shown here because it maps directly to the
package extra:

```bash
python3 -m pip install -e ".[docs]"
```

`quartodoc` generates the API reference pages. Quarto renders the website.
The docs extra also installs Jupyter so Quarto can execute Python code chunks
embedded in `.qmd` pages.

If your main project environment is on Python 3.14, it is safer to build the
docs in a separate Python 3.11 or 3.12 virtualenv until `quartodoc` fully
settles its Python 3.14 support.

## Build the site

From the repository root:

```bash
./scripts/build-docs.sh
```

The build script uses `uv run --extra docs` to generate the API reference
from the local checkout. Quarto renders the examples without executing
them. Some examples download data, replace tables or remove files.

Then publish using

```bash
./scripts/publish-docs.sh
```

That script runs:

```bash
./scripts/build-docs.sh
quarto publish gh-pages docs --no-render
```

For local iteration:

```bash
uv run --extra docs quartodoc build --config docs/_quarto.yml --watch
uv run --extra docs quarto preview docs --no-execute
```

## Content layout

- `docs/index.qmd`: site landing page
- [Command-line guide](cli.qmd)
- [Plain-text guide for agents](../db2pq/llms.txt) shipped with the package.
  Quarto copies it to `docs/llms.txt` before rendering.
- `docs/authentication.qmd`: WRDS authentication and credential-handling guide
- `docs/data-management.qmd`: adapted research data-management guide
- `docs/using-parquet-with-polars.qmd`: downstream analysis guide for repository users
- `docs/wrds-to-pq.qmd`: WRDS to Parquet workflow guide
- `docs/wrds-to-pg.qmd`: WRDS to PostgreSQL workflow guide
- `docs/pg-to-pq.qmd`: PostgreSQL to Parquet workflow guide
- `docs/pq-to-pg.qmd`: Parquet to PostgreSQL workflow guide
- `docs/reference/`: generated API reference output
