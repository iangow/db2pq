# Working with db2pq

For tasks using an installed copy of `db2pq`, run `python -m db2pq guide`
to read its offline instructions. In this repository, see the
[agent guide](db2pq/llms.txt) and [command-line examples](docs/cli.qmd).

For unattended Python runs, set `DB2PQ_NONINTERACTIVE=1`. The CLI never
prompts. Check the nearest `.env` before a download. Explicit arguments
take priority, then project settings, then shell variables. This includes
the WRDS account, `DATA_DIR` and the Python prompt setting. If WRDS credentials
are missing, report the error and stop the download. Keep passwords
out of code, logs and messages.

## Local data

- From the shell, use `db2pq doctor --json`, `db2pq inventory --schema crsp`
  and `db2pq check crsp.dsf comp.funda --json`. These commands work
  offline. A matching password file entry does not verify WRDS access.
  `check` exits with `1` for missing or unreadable inputs and `2` for errors.
- `db2pq update crsp.msf --dry-run` checks local destinations. Without
  `--dry-run`, the command reads WRDS unless `--database NAME` selects
  another PostgreSQL database. Use `--archive` to keep the previous file
  or set `DB2PQ_ARCHIVE=1` for the CLI. Check the default with `db2pq doctor`.
  For `--obs` and `--keep`, use a separate `--data-dir` or `--alt-table-name`.
- Check `db2pq.inventory.data_dir_info()` before writing. When `source`
  is `"cwd"`, the default destination is the working directory.
- Use `db2pq.pq_check(["crsp.dsf", "comp.funda"])` to check required files
  and `db2pq.pq_inventory("crsp")` to inspect a schema. Both read local
  Parquet metadata without opening a database connection.
- A readable footer does not establish that a file is complete or current.
  Use a separate `data_dir` or `alt_table_name` for subsets and test exports.
- `wrds_update_pq()` returns an `UpdateResult`. Check `result.status` for
  `"written"`, `"up_to_date"`, `"missing_table"`, `"unknown_source_date"`
  or `"no_rows"`. Only `"written"` sets `result.path` to a file path.
  Otherwise `result.path` is `None`.

## Development

Run `uv run --extra dev python -m pytest` for the offline suite. Add
`--run-pg` for self-contained PostgreSQL tests, `--run-pg-data` for tests
with preloaded tables or `--run-wrds` for live WRDS. See `CONTRIBUTING.md`.
After changing public functions or docstrings, update the exports in
`scripts/generate_public_api.py` and regenerate `db2pq/_public_api.py`
with `uv run python scripts/generate_public_api.py`.

## Releases

When bumping the version in `pyproject.toml`, update `__version__` in
`db2pq/__init__.py` in the same change. Run `tests/test_version.py` to
check that they agree.

Follow [RELEASING.md](RELEASING.md) to keep
[GitHub Releases](https://github.com/iangow/db2pq/releases) in sync with
PyPI. For each release, use the annotated `X.Y.Z` tag and the matching
`CHANGELOG.md` entry. Verify that the release is public before reporting
it as published. If publication is pending, flag the outstanding step.
