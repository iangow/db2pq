# db2pq: export PostgreSQL and WRDS data to Parquet

`db2pq` is a Python library for moving data from PostgreSQL into Apache Parquet files.
It is designed for both general PostgreSQL sources and the WRDS PostgreSQL service.

See the [command-line guide](https://iangow.github.io/db2pq/cli.html)
or read the [agent guide](https://iangow.github.io/db2pq/llms.txt) offline with `db2pq guide`.

If you are contributing to the project, see `CONTRIBUTING.md` for the
recommended local development workflow.

## What it does

- Export a single PostgreSQL table to Parquet.
- Export an Ibis PostgreSQL table expression to Parquet.
- Export all tables in a PostgreSQL schema to Parquet.
- Export WRDS tables to Parquet.
- Update Parquet files only when the WRDS source table is newer.
- Mirror WRDS tables into a local PostgreSQL database.
- Read `last_modified` metadata embedded in Parquet files.
- Check which local tables are available before starting an analysis.

## Installation

Install from PyPI:

```bash
pip install --upgrade db2pq
```

This installs the bundled `psycopg` PostgreSQL client dependency, so most users
do not need a separate system `libpq` installation.
The standard installation supports DuckDB and ADBC exports and local Parquet
inspection without pandas, Polars or Ibis.

Install optional SAS support if you use WRDS SAS metadata checks, especially
when you want WRDS refresh logic based on the SAS-side source timestamps used by `wrds_update_pq(..., use_sas=True)`:

```bash
pip install --upgrade "db2pq[sas]"
```

Install optional pandas support for the traditional DataFrame summaries
from `pq_last_modified()`.

```bash
pip install --upgrade "db2pq[pandas]"
```

Install optional Ibis support if your workflow builds PostgreSQL queries with
Ibis expressions and you want to export those query results directly to
Parquet with `ibis_to_pq(...)`:

```bash
pip install --upgrade "db2pq[ibis]"
```

## Environment variables

Explicit Python arguments and command-line options take priority.
For other settings, `db2pq` looks for the nearest `.env` starting in the
working directory and searching up through its parents. Values in that
file take precedence over exported shell variables. For example, a project's
`WRDS_ID` determines which account to use even if your shell exports a
different ID. Keys absent from the file still use the shell.

Connection defaults:

- `PGUSER`: PostgreSQL user (falls back to local OS user)
- `PGHOST`: PostgreSQL host (default: `localhost`)
- `PGDATABASE`: PostgreSQL database (default: `PGUSER`)
- `PGPORT`: PostgreSQL port (default: `5432`)

WRDS + output defaults:

- `WRDS_ID`: WRDS username (required for WRDS helpers unless passed directly)
- `WRDS_USER`: accepted as a synonym for `WRDS_ID` for compatibility with Tidy Finance-style setups
- `WRDS_PASSWORD`: if present and no WRDS `.pgpass` entry exists, `db2pq` can offer to save it to `.pgpass`
- `DATA_DIR`: base directory where Parquet files are written
- `DB2PQ_ENGINE`: default export engine (`duckdb` or `adbc`)
- `DB2PQ_ARCHIVE`: set to `1` to archive files replaced by `db2pq update`
- `DB2PQ_NONINTERACTIVE`: set to `1` to disable Python credential prompts

For example, a project's `.env` might contain these two lines.

```bash
WRDS_ID=your_wrds_id
DATA_DIR=~/pq_data
```

If `WRDS_ID` is not set, WRDS helpers such as `wrds_update_pq()` and
`wrds_pg_to_pq()` will prompt for it on first use and suggest adding it to a
local `.env` file in the calling project. If your WRDS PostgreSQL password is
not yet stored in `~/.pgpass` (or `PGPASSFILE`), `db2pq` will prompt for it
securely and save it for future connections. For compatibility with the Tidy
Finance Python setup, `db2pq` also recognizes `WRDS_USER` and can offer to
copy `WRDS_PASSWORD` into `.pgpass`.

`db2pq update` never prompts for credentials. For unattended Python runs,
set `DB2PQ_NONINTERACTIVE=1` in the project's `.env` or export it if the
project leaves it unset. A missing WRDS username or password raises a
`ValueError` before the download starts. Run once with prompts enabled
to save your password.

## Inspect local files from the command line

Use `db2pq` or `python -m db2pq` to inspect your setup and the files
available for an analysis. These commands run locally, never prompt for
credentials and do not modify the files.

```bash
db2pq --version
db2pq doctor
db2pq inventory --schema crsp
db2pq check crsp.dsf comp.funda --json
```

- `doctor` reports the data directory, engine, archive and prompt settings and whether
  WRDS credentials are configured. It does not test a login.
- `inventory` (also called `status`) lists active Parquet files. Omit
  `--schema` to include all schemas.
- `check` groups the requested files into `present`, `missing` and
  `unreadable`. A readable footer does not establish completeness or freshness.

All three commands accept `--data-dir PATH` to override `DATA_DIR` and
`--json` for machine-readable output.

| Exit code | Meaning |
|---|---|
| `0` | The report ran successfully, including any warnings from `doctor`, or all required files passed `check`. |
| `1` | At least one file requested by `check` was missing or unreadable. |
| `2` | Invalid arguments or a configuration error prevented the command from running. |

Reports go to standard output, including a failed check. Errors with exit
code `2` go to standard error, as a JSON object with an `error` field
when `--json` is set.

## Update Parquet files from the command line

`db2pq update` uses WRDS by default. Set `WRDS_ID` and configure the
PostgreSQL password file first. To use another PostgreSQL database, pass
`--database NAME` and set `PGHOST`, `PGPORT` and `PGUSER` as needed.

```bash
db2pq update crsp.msf
db2pq update crsp.msf crsp.msi --archive --json
db2pq update crsp.msf --database research --data-dir ./local --dry-run
```

The command compares the source date with the date in the local file.
`--force` bypasses this comparison. `--archive` saves the previous file
before replacement. `--dry-run` checks local destinations without logging
in or writing files. It cannot tell whether a newer source is available.

To archive by default, put `DB2PQ_ARCHIVE=1` in your project's `.env` or
export it in the shell. Archiving is off if unset. Use `--archive` or
`--no-archive` to override the setting for one command. The Python API
continues to use its `archive=` argument.

To export a sample, give it a separate name or data directory.

```bash
db2pq update comp.funda --keep '^(gvkey|datadate|at|sale)$' --obs 1000 \
    --alt-table-name funda_sample
```

`--keep` and `--drop` take regular expressions. Repeat `--col-type` for
each type override, e.g. `--col-type lpermno=int32 --col-type lpermco=int32`.
Use `db2pq update --help` for all options.

The command never prompts. Exit code `0` means every table was written or
already current (`up_to_date`), or every dry-run destination passed.
A missing table, unknown source date, empty result or unreadable destination
gives code `1` after processing the remaining tables. Code `2` stops the
command on an error. The JSON report includes the effective archive
setting and the outcome for each completed table.

## Inspect local files from Python

```python
from db2pq import pq_check, pq_inventory

rows = pq_inventory("crsp")
check = pq_check(["crsp.dsf", "comp.funda"])
print(check["missing"])
```

`pq_inventory()` returns a list of dictionaries with row and column counts,
file sizes and source metadata. `pq_check()` reports absent files and files
whose Parquet metadata cannot be read. Neither helper connects to WRDS or
creates directories. A readable file can still be a subset or an older vintage.

For a Polars DataFrame, pass the records directly to Polars.

```python
import polars as pl

inventory = pl.DataFrame(rows, infer_schema_length=None)
```

For a single file, `pq_last_modified()` returns the original metadata string.
For summaries, use `as_records=True` to get a list of dictionaries in any
environment. By default, summaries use pandas if installed and plain records
otherwise.

## WRDS SSH setup (for SAS-based metadata)

`wrds_update_pq(..., use_sas=True)` uses SSH to execute SAS remotely. Configure
an SSH key for your WRDS account first:

```bash
ssh-keygen -t ed25519 -C "your_wrds_id@wrds"
cat ~/.ssh/id_ed25519.pub | \
ssh your_wrds_id@wrds-cloud-sshkey.wharton.upenn.edu \
"mkdir -p ~/.ssh && chmod 700 ~/.ssh && \
 cat >> ~/.ssh/authorized_keys && chmod 600 ~/.ssh/authorized_keys"
```

## Workflows

### 1) WRDS to Parquet

Use this path when WRDS is the source of truth and the Parquet repository is
the destination.

Most users should start with `wrds_update_pq()`, which updates only when the
WRDS source appears newer than the existing Parquet file:

```python
from db2pq import wrds_update_pq

result = wrds_update_pq("dsi", "crsp")
if result.status not in {"written", "up_to_date"}:
    raise RuntimeError(f"Could not refresh crsp.dsi ({result.status})")
```

`wrds_update_pq()` returns an `UpdateResult`. The example above continues
if the export wrote a file or the local copy was already up to date.
The other possible statuses are `"missing_table"`, `"unknown_source_date"`
and `"no_rows"`. To get the previous return value, use `result.path`.
It holds the path as a string if the export wrote a file and `None` otherwise.

Use `wrds_pg_to_pq()` when you want a direct export without the update check:

```python
from db2pq import wrds_pg_to_pq

wrds_pg_to_pq(
    table_name="dsi",
    schema="crsp",
    wrds_id="your_wrds_id",  # or set WRDS_ID in the environment
)
```

Use `wrds_sql_to_pq()` when you want to run a custom SQL query against WRDS
and save the result into the standard Parquet repository layout:

```python
from db2pq import wrds_sql_to_pq

wrds_sql_to_pq(
    sql="""
        SELECT gvkey, datadate, fyear, at
        FROM comp.funda
        WHERE indfmt = 'INDL'
          AND datafmt = 'STD'
          AND consol = 'C'
          AND popsrc = 'D'
          AND fyear BETWEEN 1991 AND 2008
    """,
    table_name="funda",
    schema="comp",
    alt_table_name="funda_filtered",
)
```

To [reuse a SQL export](https://iangow.github.io/db2pq/wrds-to-pq.html#reusing-the-results-of-a-sql-query), choose one of two options.

- `skip_existing=True` returns the existing file's path without contacting WRDS.
- `update_from="comp.funda"` checks the update date of that WRDS table and runs the query when the file is missing, undated or older than the source.

Only the named table is checked.
Omit both options to rerun a changed query or to pick up changes to other inputs.

Common options on this path:

- `where` to filter rows before export
- `keep` / `drop` to select columns
- `alt_table_name` to rename the Parquet file
- `archive=True` to archive replaced files
- `use_sas=True` when you want SAS-based metadata for the update check

If `WRDS_ID` is missing, `db2pq` will ask for it and suggest adding
`WRDS_ID=...` to your project's `.env` file. If no matching WRDS password is
found in `.pgpass`, `db2pq` will prompt for your WRDS PostgreSQL password and
store it for next time.

### 2) WRDS to PostgreSQL

Use this path when you want to materialize WRDS tables into a local PostgreSQL
database first.

`wrds_update_pg()` is the main helper here:

```python
from db2pq import wrds_update_pg

wrds_update_pg(
    table_name="dsi",
    schema="crsp",
    dbname="research",
)
```

This path is useful when you want to:

- keep a local PostgreSQL mirror of selected WRDS tables
- build indexes or comments locally with `process_sql()` and `set_table_comment()`
- decouple downstream Parquet generation from live WRDS access

Related helpers:

- `wrds_get_tables(schema, wrds_id=None)` to list WRDS tables
- `process_sql(sql, ...)` to run SQL against the destination PostgreSQL database
- `set_table_comment(...)` to manage destination table comments

### 3) Local PostgreSQL to Parquet

Use this path when the source table is already in your local PostgreSQL
database, including tables created by `wrds_update_pg()`.

`pg_update_pq()` applies the same date comparison to a local PostgreSQL
source. It returns the path of the file it wrote or `None` if it wrote nothing.

```python
from db2pq import pg_update_pq

pg_update_pq(
    table_name="dsi",
    schema="crsp",
    database="research",
)
```

This path relies on the local PostgreSQL table comment for change detection.
If the table has no parseable last-modified comment, `pg_update_pq()` will not
export by default and will tell you to use `force=True`.

Use `db_to_pq()` when you want a direct local PostgreSQL to Parquet export
without the update check:

```python
from db2pq import db_to_pq

pq_file = db_to_pq(
    table_name="my_table",
    schema="public",
    host="localhost",
    database="mydb",
)

print(pq_file)
```

These examples use the default DuckDB-backed path. `engine="adbc"` is available,
but ADBC-based paths should currently be treated as experimental.

Use `db_schema_to_pq()` when you want to export an entire local PostgreSQL
schema:

```python
from db2pq import db_schema_to_pq

files = db_schema_to_pq(schema="public")
print(files)
```

### Other Export Path

`ibis_to_pq()` remains available when your starting point is an Ibis table
expression rather than a table name:

```python
from db2pq import ibis_to_pq

expr = con.table("my_table").filter(lambda t: t.id > 100)
ibis_to_pq(expr, "my_table.parquet", compression="zstd")
```

## Parquet layout

Files are organized as:

```text
<DATA_DIR>/<schema>/<table>.parquet
```

For example:

```text
/data/crsp/dsi.parquet
```

When `archive=True`, replaced files are moved under:

```text
<DATA_DIR>/<schema>/<archive_dir>/<table>_<timestamp>.parquet
```

## How it works

At a high level, the core PostgreSQL-to-Parquet flow has three stages:

1. Query planning
   `db2pq` inspects PostgreSQL metadata, applies `keep` / `drop`,
   normalizes user-supplied `col_types`, handles timestamp conversion rules,
   and builds a SQL `SELECT`.

2. Query execution
   The planned query is executed through either:
   - `engine="duckdb"`: DuckDB reads PostgreSQL and produces Arrow output
   - `engine="adbc"`: the PostgreSQL ADBC driver streams Arrow record batches directly

3. Parquet writing
   PyArrow writes the resulting Arrow batches/tables to Parquet, normalizing
   timestamps, repairing eligible decimal columns on the ADBC path, and
   buffering row groups with both row-count and byte-size limits.

This means the main export helpers now share the same SQL-planning logic even
when they use different execution engines.

### Engine defaults

`"duckdb"` remains the default engine. You can override it per call:

```python
db_to_pq("dsi", "crsp", engine="duckdb")
```

or, if you specifically want the ADBC path for a session, set a process-wide
default:

```python
from db2pq import set_default_engine

set_default_engine("adbc")
```

You can inspect the current setting with `get_default_engine()`, and the
environment variable `DB2PQ_ENGINE` provides the same kind of session-level
default when you prefer configuration outside Python.

In general, DuckDB-backed paths are the stable default. ADBC-backed paths are
still experimental and may be faster or slower depending on the workload and
driver behavior. If you need the most reliable path, prefer `engine="duckdb"`.

## Public API

From `db2pq`:

- `db_to_pq(table_name, schema, ...)`
- `pg_update_pq(table_name, schema, ...)`
- `ibis_to_pq(table, out_file, engine=None, **writer_kwargs)`
- `wrds_pg_to_pq(table_name, schema, ...)`
- `db_schema_to_pq(schema, ...)`
- `wrds_update_pq(table_name, schema, ...)`
- `wrds_update_schema(schema, ...)`
- `pq_list_files(schema, data_dir=None, archive=False, archive_dir=None)`
- `pq_inventory(schema=None, *, data_dir=None)`
- `pq_check(tables, *, data_dir=None)`
- `pq_last_modified(table_name=None, schema=None, data_dir=None, file_name=None, archive=False, archive_dir="archive", *, as_records=False)`
- `pq_archive(table_name=None, schema=None, data_dir=None, file_name=None, archive_dir=None)`
- `pq_restore(file_basename, schema, data_dir=None, archive=True, archive_dir=None)`
- `pq_remove(table_name=None, schema=None, data_dir=None, file_name=None, archive=False, archive_dir="archive")`
- `db_schema_tables(schema, ...)`
- `wrds_get_tables(schema, wrds_id=None)`
- `wrds_update_pg(table_name, schema, ...)`
- `pq_to_pg(table_name, schema, ...)`
- `pq_update_pg(table_name, schema, ...)`
- `process_sql(sql, ...)`
- `set_table_comment(schema=..., table_name=..., comment=..., ...)`
- `get_wrds_username(wrds_id=None)`
- `get_wrds_conninfo(username=None)`
- `find_pgpass_entry(conninfo, **kwargs)`
- `has_pgpass_password(conninfo, **kwargs)`
- `save_password(conninfo, password=None, **kwargs)`
- `ensure_wrds_credentials(wrds_id=None, interactive=True)`
- `set_default_engine(engine)`
- `get_default_engine()`
- `close_adbc_cached()`

The main workflow entry points are:

- WRDS to Parquet: `wrds_update_pq()`, `wrds_pg_to_pq()`
- WRDS to PostgreSQL: `wrds_update_pg()`
- Local PostgreSQL to Parquet: `pg_update_pq()`, `db_to_pq()`, `db_schema_to_pq()`
- Parquet to PostgreSQL: `pq_update_pg()`, `pq_to_pg()`

`wrds_update_pq()` supports SQL-style filtering via `where`, for example:

`wrds_update_pq("funda", "comp", where="indfmt = 'INDL' AND datafmt = 'STD'")`

`pg_update_pq()` provides the same update-to-parquet pattern for a local
PostgreSQL source table, using the local table comment for change detection.

`pq_update_pg()` provides the reverse update path from a parquet file in the
local repository into PostgreSQL, using parquet `last_modified` metadata for
change detection.

## Notes

- WRDS PostgreSQL access uses host `wrds-pgdata.wharton.upenn.edu` and port `9737`.
- `batched=True` (default) lowers memory usage for large tables.
- `engine="adbc"` streams Arrow record batches directly from PostgreSQL into
  Parquet and may reduce RAM use versus the default DuckDB path.
- `numeric_mode=None` (the default) keeps engine-specific "least
  interference" behavior: DuckDB preserves PostgreSQL `NUMERIC` columns as
  Arrow decimals, while ADBC defaults to text-backed numerics.
- `numeric_mode="text"` casts PostgreSQL `NUMERIC` columns to `TEXT` on both
  engines.
- `numeric_mode="float64"` casts PostgreSQL `NUMERIC` columns to `DOUBLE
  PRECISION` on both engines.
- `numeric_mode="decimal"` preserves native decimal output on DuckDB. On the
  ADBC path it transports numerics as `TEXT` and converts eligible columns
  back to Arrow decimals using PostgreSQL precision/scale metadata. Columns
  without usable metadata remain strings. `col_types` still takes precedence
  over the mode.
- `col_types` can be used to cast selected columns before writing Parquet.
- `keep`/`drop` accept regex pattern(s) in both `wrds_update_pq()` and
  `wrds_update_pg()`. If both are supplied, `drop` is applied before `keep`.
- `tz` defaults to `"UTC"` in both update paths:
  `wrds_update_pq()` uses it to interpret source naive timestamps before writing
  timezone-aware UTC parquet timestamps; `wrds_update_pg()` converts source
  `timestamp without time zone` columns using `AT TIME ZONE '<tz>'`.
- `process_sql()` executes SQL against the PostgreSQL destination resolved from
  the same `PGUSER`/`PGHOST`/`PGDATABASE`/`PGPORT` defaults used by
  `wrds_update_pg()`.
- `set_table_comment()` can be used the same way for destination PostgreSQL
  table comments without passing an engine argument.

## Development

Run editable install in this repository:

```bash
pip install -e .
```

With optional SAS dependency:

```bash
pip install -e ".[sas]"
```

## Project docs

- Docs index: `docs/README.md`
- Contributor guide: `CONTRIBUTING.md`
- Release process: `RELEASING.md`
- Changelog: `CHANGELOG.md`

## License

MIT License. See `LICENSE`.

## Project manifests

The development version provides `check_data()`, `fetch_data()` and
`update_data()` for project inputs. A minimal `data_manifest.toml` needs
only the download groups:

```toml
[[wrds]]
tables = ["comp.funda", "crsp.dsi"]
```

```python
import db2pq

files = db2pq.check_data(data_dir="./data")
preview = db2pq.fetch_data(data_dir="./data", dry_run=True)
# After inspecting the preview and configuring WRDS access:
# db2pq.fetch_data(data_dir="./data")
# db2pq.update_data(data_dir="./data", archive=True)
```

Each result is a list of records with `schema`, `table`, `status` and `path`.
Checks and previews are offline and create no files. Fetch downloads missing
files only, leaving existing and unreadable files alone. Updates must be
requested explicitly; completed updates recheck the local files and also
report `update_status`, the underlying `UpdateResult.status`.
A readable footer does not establish completeness or freshness.

For optional named selections, add

```toml
[datasets]
analysis = ["comp.funda"]
intro = []

[helpers]
analysis = ["crsp.dsi"]
```

Use `db2pq.check_data("analysis", data_dir="./data")`, pass a list of keys,
or omit the selection for all keys. Keys are exact: filenames and suffixes
are not transformed. Use `section="chapters"` with an existing book manifest.
Selections include helper tables and follow the `[[wrds]]` download order.
A single-table group can declare column types with
`options = ["--col-type", "column=int32"]`. The whole manifest is validated
before any transfer, and arbitrary command-line flags are rejected.
Empty selections need no data directory or credentials.

The TOML parser is built into Python 3.11 and later; older supported versions
install `tomli` automatically. No separate parser installation is needed.
