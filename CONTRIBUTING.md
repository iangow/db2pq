# Contributing

## Development setup

```bash
git clone git@github.com:iangow/db2pq.git
cd db2pq
uv sync --extra dev
```

Optional SAS support:

```bash
uv sync --extra dev --extra sas
```

Optional docs tooling:

```bash
uv sync --extra dev --extra docs
```

If you prefer `uv pip`, this is equivalent:

```bash
uv pip install -e ".[dev]"
```

## Local workflow

1. Create a branch for your change.
2. Make code and documentation updates together.
3. Commit with a clear message.
4. Open a pull request (or merge directly if you are maintaining solo).

## Testing

The default suite runs offline, including simulated responses for all five
outcomes of `wrds_update_pq()`. The command-line tests run both `db2pq`
and `python -m db2pq` with closed standard input and isolated settings.

```bash
uv run --extra dev python -m pytest
```

Each flag adds a group of integration tests. You can combine flags or
use `-m` to narrow the selection.

| Flag | What the tests need | Run this group alone |
|---|---|---|
| `--run-pg` | A writable PostgreSQL database | `--run-pg -m local_pg` |
| `--run-pg-data` | Preloaded PostgreSQL tables such as `crsp.msf_v2` | `--run-pg-data -m local_data` |
| `--run-wrds` | A working WRDS account | `--run-wrds -m wrds` |

For a local development run with both offline and PostgreSQL tests, use

```bash
uv run --extra dev python -m pytest --run-pg
```

The PostgreSQL tests create uniquely named objects in the `public` schema
and remove them after each test. They compare the values inserted into
PostgreSQL with the Parquet file and the table imported back through
DuckDB and ADBC. They also check all five update outcomes by directing
the WRDS helper to local PostgreSQL. The CLI tests use `update --database`
with each engine to check column selection, type overrides and archiving.

The WRDS tests each read two type names from the PostgreSQL catalog
and write to a temporary directory. They use the configured WRDS account
without prompting. Check the project's `.env` before running live tests.
Its `WRDS_ID` or `WRDS_USER` takes precedence over an exported username.
A missing credential or failed login fails the requested live test.

All three integration groups run `db2pq inventory` and `db2pq check`
against temporary files from the existing exports. These checks add no
database queries.

### Local database configuration

By default, both source and destination use the database `test`.
Set `DB2PQ_TEST_DB` to use a different database for both. The fixtures
read `PGHOST`, `PGPORT` and `PGUSER` from the environment or the project's
`.env`. Tests skip if the database or a required preloaded table is unavailable.

You can override the source and destination independently.

```bash
export DB2PQ_TEST_SRC_PGUSER=...
export DB2PQ_TEST_SRC_PGHOST=...
export DB2PQ_TEST_SRC_PGPORT=...
export DB2PQ_TEST_SRC_DB=...
export DB2PQ_TEST_DST_PGUSER=...
export DB2PQ_TEST_DST_PGHOST=...
export DB2PQ_TEST_DST_PGPORT=...
export DB2PQ_TEST_DST_DB=...
```

### Notes for agents

Use the offline suite for routine checks. Opt in to integration tests when
the relevant database is available. Tests using the PostgreSQL fixtures in
`tests/conftest.py` automatically receive the `local_pg` marker. Use
`require_source_table(...)` for tests that depend on existing tables.
These also receive the `local_data` marker. Mark live WRDS tests with
`@pytest.mark.wrds` and use a temporary data directory.

## Documentation

Build the documentation site with:

```bash
./scripts/build-docs.sh
```

For local docs iteration, prefer:

```bash
uv run --extra docs quartodoc build --config docs/_quarto.yml --watch
uv run --extra docs quarto preview docs --no-execute
```

These `uv` commands resolve `db2pq` from the local editable checkout, so docs
development uses in-repo changes rather than the latest PyPI release.

## Versioning

This project uses semantic versioning:

- Patch (`0.1.x`) for bug fixes and documentation-only changes.
- Minor (`0.x.0`) for backwards-compatible feature additions.
- Major (`x.0.0`) for breaking changes.

Update the version in `pyproject.toml` before tagging a new release.

## Documentation expectations

- Keep `README.md` accurate for installation and quickstart.
- Record user-visible changes in `CHANGELOG.md`.
- Follow `RELEASING.md` for tag and release creation.
