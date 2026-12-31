# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0] - 2026-12-31

### Added

- `check_data()`, `fetch_data()` and `update_data()` select WRDS inputs from
  project TOML manifests. Minimal `[[wrds]]`-only manifests need no chapter
  structure. Optional named selections use exact keys and a configurable section.
- Missing-file fetches stage and validate transfers and never replace existing
  destinations. Checks and dry runs are offline; unreadable files are preserved.
- Python versions before 3.11 install the required `tomli` parser automatically.

## [0.5.0] - 2026-12-22

### Added

- `wrds_sql_to_pq(..., skip_existing=True)` reuses an existing file without checking credentials or contacting WRDS.
- `wrds_sql_to_pq(..., update_from="schema.table")` checks one WRDS table's update date and records its comment in the Parquet metadata.
  The query runs if the output is missing, undated or older than the source.
  Both [options](https://iangow.github.io/db2pq/wrds-to-pq.html#reusing-the-results-of-a-sql-query) return the path of the new or reused file.

## [0.4.1] - 2026-12-16

### Added

- Run `db2pq guide` or `python -m db2pq guide` to read the
  [agent guide](https://iangow.github.io/db2pq/llms.txt) offline.
  Each installation includes its own copy of `llms.txt`.
- `db2pq doctor --json` now includes an `agent_guide` field with the command
  to run. The plain-text report is unchanged.

## [0.4.0] - 2026-12-16

### Added

- Added a [command-line guide](https://iangow.github.io/db2pq/cli.html)
  and [plain-text instructions for agents](https://iangow.github.io/db2pq/llms.txt).
- Added read-only `doctor`, `inventory` (also `status`) and `check` commands
  to `db2pq` and `python -m db2pq`, with `--json` for scripts
  ([#12](https://github.com/iangow/db2pq/issues/12)).
- Added `db2pq update` for one or more WRDS tables or another PostgreSQL
  database. Use `--dry-run` to check destinations offline. Set
  `DB2PQ_ARCHIVE=1` to keep previous copies by default. The `--archive`
  and `--no-archive` options override this setting.
- Added `pq_inventory()` and `pq_check()` for inspecting Parquet metadata
  and checking required inputs with plain Python dictionaries.
- Added `DB2PQ_NONINTERACTIVE=1` for unattended runs and
  `PromptUnavailableError` for credential prompts that reach end of input.
  The CLI, inventory helpers and unattended mode build on Bryce Wang's
  [pull request #10](https://github.com/iangow/db2pq/pull/10).
- Added `pq_last_modified(..., as_records=True)` for summaries without pandas.

### Changed

- **Breaking change.** `wrds_update_pq()` now returns an `UpdateResult`.
  Use `result.status` to distinguish the five outcomes and `result.path`
  to get the written file path or `None` ([#13](https://github.com/iangow/db2pq/issues/13)).
- Moved Ibis and its pandas dependency to the `ibis` extra. Install
  `db2pq[ibis]` to work with Ibis expressions. Multi-file summaries from
  `pq_last_modified()` retain their pandas output when pandas is available
  and return records otherwise.
- **Breaking change.** The nearest `.env` now takes precedence over shell
  settings, including the WRDS account, data directory, PostgreSQL defaults
  and Python prompt setting. Explicit arguments still take priority.
  `db2pq update` always runs without prompting.
- Read file-level `last_modified` metadata written by Polars as well as
  metadata embedded in the Arrow schema.

### Fixed

- Preserve existing archives when multiple exports have the same source date.
- Apply inferred numeric types only to selected columns. Accept type aliases
  such as `float64` in DuckDB exports.
- Corrected `db2pq.__version__`, which still reported `0.2.10` in release
  `0.3.0` ([#14](https://github.com/iangow/db2pq/issues/14)).

## [0.3.0] - 2026-04-09

### Added

- Added `rename=` support on the single-table PostgreSQL and WRDS workflows,
  including `db_to_pq()`, `pg_update_pq()`, `db_to_pg()`, `wrds_pg_to_pq()`,
  `wrds_update_pq()`, `wrds_pg_to_pg()`, and `wrds_update_pg()`.
- Added tests covering SQL planning and public-helper forwarding for column
  renaming.
- Added generated public API shims via `scripts/generate_public_api.py` so
  top-level `help(...)` reflects current public signatures and docstrings.

### Changed

- Improved public API docstrings to use clearer type information for rendered
  reference tables and interactive help.
- Expanded the workflow documentation for PostgreSQL and WRDS paths to explain
  `rename=` and clarify that `col_types=` refers to output names after
  renaming.
- Local PostgreSQL helpers now preserve the pre-existing connection behavior
  first and only fall back to `.pgpass` prompting/saving on authentication-like
  failures.

## [0.2.10] - 2026-03-31

### Added

- Added `wrds_sql_to_pq()` as a public API for running arbitrary SQL against
  WRDS PostgreSQL and writing the result into the standard Parquet repository
  layout.
- Added unit tests covering the DuckDB and ADBC execution paths for
  `wrds_sql_to_pq()`.

### Changed

- Updated the README with a documented example of query-based WRDS-to-Parquet
  export.

## [0.2.9] - 2026-03-31

### Added

- Added tests covering local PostgreSQL export progress reporting, default
  PostgreSQL environment loading from `.env`, and missing WRDS source tables.

### Changed

- Improved progress output for PostgreSQL-to-Parquet exports with table-level
  updates and better transfer sizing during Arrow batch processing.
- Refined DuckDB and ADBC export paths to use the shared progress reporting and
  batch handling improvements.
- PostgreSQL default connection resolution now loads `.env` values for local
  connection settings.

### Fixed

- `wrds_update_pq()` now handles missing WRDS source tables gracefully instead
  of failing deep in the export path.

## [0.2.8] - 2026-03-28

### Added

- Public destination-PostgreSQL helpers `process_sql()` and
  `set_table_comment()`.
- `wrds_get_tables()` for listing WRDS tables in a schema.
- `pg_update_pq()` as the local PostgreSQL analogue of `wrds_update_pq()`.
- `pq_to_pg()` and `pq_update_pg()` for loading Parquet repository tables into
  PostgreSQL, with DuckDB and experimental ADBC engine paths.

### Changed

- `set_table_comment()` now works as both an internal connection-based helper
  and a public wrapper that resolves the same destination PostgreSQL defaults
  used by `wrds_update_pg()`.
- `wrds_update_pg()` now handles missing destination tables explicitly and can
  use SAS-derived metadata for freshness and comment propagation.
- `README.md` is now organized around the main workflow paths: WRDS to Parquet,
  WRDS to PostgreSQL, local PostgreSQL to Parquet, and Parquet to PostgreSQL.
- Documented DuckDB as the stable default engine and ADBC as experimental.
- Improved DuckDB Parquet-to-PostgreSQL loading by creating the destination
  table schema first and then inserting rows, which benchmarked faster than the
  previous CTAS path on local tests.

### Fixed

- `pg_update_pq()` now explains when source table comments do not contain
  parseable last-modified metadata and suggests `force=True`.
- `pq_update_pg()` now explains when source Parquet files do not contain
  parseable `last_modified` metadata and suggests `force=True`.

## [0.2.7] - 2026-03-27

### Added

- Process-wide engine defaults via `set_default_engine()`,
  `get_default_engine()`, and `DB2PQ_ENGINE`.
- Cached PostgreSQL ADBC database handles via `close_adbc_cached()`.
- Shared `col_types` normalization so common Arrow-style and PostgreSQL-style
  type names work consistently across export and update paths.
- A local integration test suite for the core PostgreSQL paths.
- A `benchmarks/` directory with benchmark and probe scripts used during
  development.

### Changed

- Refactored PostgreSQL query planning into a shared layer used by the ADBC,
  DuckDB, and PostgreSQL update paths.
- Removed Ibis from the core DuckDB PostgreSQL-to-Parquet export flow.
- Improved ADBC Parquet writing by buffering with both row-count and byte-size
  limits, reducing wide-table memory blowups while preserving streamed writes.
- Refactored `ibis_to_pq()` to use the shared `engine="duckdb"` and
  `engine="adbc"` PostgreSQL export paths instead of its previous
  ADBC-only implementation.
- `wrds_update_pg()` now normalizes Arrow-style `col_types` such as `int32`
  into PostgreSQL casts such as `integer`.
- `wrds_update_pq()` update checks now respect `alt_table_name` correctly.
- Updated README documentation with a high-level architecture overview and
  engine-default behavior.
- Updated the local benchmark script to derive its default PostgreSQL database
  from the local connection defaults instead of a hard-coded username.
 
## [0.2.5] - 2026-03-23

### Added

- Added `ibis_to_pq()` as a public API for exporting PostgreSQL-backed
  Ibis table expressions directly to Parquet.
- Added the optional `db2pq[ibis]` extra for the ADBC PostgreSQL driver
  required by `ibis_to_pq()`.

### Changed

- Updated `README.md` to document Ibis-backed Parquet exports.

## [0.2.4] - 2026-03-18

### Changed

- Switched the core PostgreSQL dependency to `psycopg[binary]` so fresh
  installs work without a separate system `libpq` setup, especially on macOS.
- Declared Python 3.9 as the minimum supported version.
- Split `psycopg` dependency resolution by Python version:
  `psycopg[binary]>=3.3.3` on Python 3.10+ and `psycopg>=3.1,<3.3`
  on Python 3.9.

## [0.2.3] - 2026-03-15

### Changed

- Reduced import-time overhead across the package by switching top-level
  exports to lazy wrappers.
- Delayed loading of heavy dependencies such as `ibis`, `pyarrow`,
  `psycopg`, and `python-dotenv` until the specific functions that need
  them are called.
- Made `from db2pq import wrds_update_pq` substantially snappier by
  trimming work from both package import and first-call setup.

## [0.2.2] - 2026-03-05

### Added

- `python-dotenv` as a dependency for environment-based defaults.
- Automatic `.env` loading when resolving default `DATA_DIR` and `WRDS_ID`.

### Changed

- Centralized WRDS ID resolution through `resolve_wrds_id()` and reused it in
  core WRDS helpers and SAS streaming helpers.
- `pq_last_updated()` now uses the shared data directory resolver.
- Updated `README.md` to document automatic `.env` loading behavior.

## [0.1.6] - 2026-02-12

### Changed

- Refined `README.md` with installation, environment, and quickstart guidance.
- Added WRDS SSH setup documentation for SAS-based metadata workflows.
- Improved API and output layout documentation.

[Unreleased]: https://github.com/iangow/db2pq/compare/0.6.0...HEAD
[0.6.0]: https://github.com/iangow/db2pq/releases/tag/0.6.0
[0.5.0]: https://github.com/iangow/db2pq/releases/tag/0.5.0
[0.4.1]: https://github.com/iangow/db2pq/releases/tag/0.4.1
[0.4.0]: https://github.com/iangow/db2pq/releases/tag/0.4.0
[0.2.9]: https://github.com/iangow/db2pq/releases/tag/0.2.9
[0.2.8]: https://github.com/iangow/db2pq/releases/tag/0.2.8
[0.2.7]: https://github.com/iangow/db2pq/releases/tag/0.2.7
[0.2.5]: https://github.com/iangow/db2pq/releases/tag/0.2.5
[0.2.4]: https://github.com/iangow/db2pq/releases/tag/0.2.4
[0.2.3]: https://github.com/iangow/db2pq/releases/tag/0.2.3
[0.2.2]: https://github.com/iangow/db2pq/releases/tag/0.2.2
[0.1.6]: https://github.com/iangow/db2pq/releases/tag/0.1.6
