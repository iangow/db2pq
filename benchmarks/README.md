# Benchmarks

This directory contains ad hoc benchmark and probe scripts used during
development of `db2pq`.

These scripts are not part of the package API and are not run automatically as
part of the test suite. They are intended to answer focused questions about
performance, connection behavior, memory use, and output characteristics.

## Scripts

- `script_local_engine_benchmark.py`
  Compare local `db_to_pq()` performance across:
  - `engine="adbc"`
  - `engine="duckdb"`
  - PostgreSQL `pg_parquet`

  Current cases include:
  - `comp.company`
  - `comp.funda`
  - `crsp.dsf`

- `script_memory_benchmark.py`
  Measure peak RSS for local ADBC exports in a subprocess, to see whether
  memory usage scales with table size.

- `script_pg_to_pg_memory_probe.py`
  Run repeated large local PostgreSQL-to-PostgreSQL writes in a subprocess and
  report both process-tree peak RSS and per-iteration in-process RSS deltas.
  Defaults target:
  - source: `postgresql://localhost:5432/igow`
  - destination: `postgresql://localhost:5433/test`
  - tables: `comp.funda`, `crsp.dsf`
  Supported writers:
  - `db_to_pg`
  - `postgres_write_pg`
  - `wrds_update_pg` using a monkeypatched local source connection
  Useful env vars:
  - `DB2PQ_MEMPROBE_WRITERS`
  - `DB2PQ_MEMPROBE_ITERATIONS`
  - `DB2PQ_MEMPROBE_FUNDA_OBS`
  - `DB2PQ_MEMPROBE_DSF_OBS`

- `script_adbc_batch_profile.py`
  Inspect incoming ADBC batch sizes (rows and bytes per batch) for selected
  local tables.

- `script_adbc_cache_demo.py`
  Demonstrate the effect of the cached ADBC database handle across repeated
  WRDS update/export calls in a single Python session.

- `script_adbc_connect_probe.py`
  Stage-by-stage timing probe for the WRDS ADBC path, including metadata
  queries, `adbc_connect`, execution, and first-batch timing.

- `script_adbc_connect_split.py`
  Split the Python ADBC connection path into:
  - `adbc_driver_postgresql.connect(uri)`
  - `adbc_driver_manager.AdbcConnection(db)`

  This helps isolate where connection startup time is spent.

- `script_adbc_connect_variants.py`
  Compare ADBC and `psycopg` connection timing for WRDS using URI parameter
  variants such as `sslmode=require` and `gssencmode=disable`.

- `wrds_remote_small_benchmark.py`
  Small-row-count WRDS benchmark used to show the fixed startup cost of the
  Python ADBC connection path compared with DuckDB.

- `wrds_polars_scan.py` compares Polars PostgreSQL scans of `ff.factors_monthly`
  and a filtered SQL query against the same rows from a DuckDB export.
  It checks values, reports type differences and verifies the Parquet
  metadata in a temporary directory. Timings cover scan creation through
  `sink_parquet()`, including connection setup and writing the file.
  This small example measures startup costs more than throughput.

  With WRDS credentials configured, run the probe from the repository root.
  The [Polars scan API](https://docs.pola.rs/api/python/stable/reference/api/polars.scan_database.html)
  is experimental. These dependencies are confined to the probe.

  ```bash
  uv run --isolated --python 3.11 --with polars==2.2.0 --with polars-database==0.1.2 python -m benchmarks.wrds_polars_scan
  ```

- [`wrds_sql_comparison.py`](wrds_sql_comparison.py) runs identical SQL against `ff.factors_daily`
  and a 250,000-row subset of `crsp.dsf`. It compares both engines in
  `wrds_sql_to_pq()` with Polars `scan_database().sink_parquet()` using
  psycopg or the same PostgreSQL ADBC library as db2pq.
  The script needs WRDS access to both tables and runs on macOS or Linux.
  See the [WRDS and local results](wrds_sql_comparison.md) for timings,
  memory use and differences in how the drivers handle decimals.

  ```bash
  uv run --isolated --python 3.11 --with polars==2.2.0 --with polars-database==0.1.2 python -m benchmarks.wrds_sql_comparison
  ```

  The two trials run in opposite order, with a fresh process for each
  export. To measure repeated calls in one process per method, use
  `compare(cases=("daily",), trials=1, calls=2)` from the module.
  Timing includes connection setup, query execution, transfer and Snappy
  Parquet output with a 100,000-row group target. Peak RSS in MiB covers
  the export process over its lifetime. A separate process checks every
  value against a psycopg query and reports the Arrow types. For PostgreSQL
  decimals, it compares the decimal spelling of floats and strings to the
  original value. This can reveal changes in scale or precision through
  the reported types even when the values compare equal.

## Notes

- Most scripts assume a local PostgreSQL database named `iangow`.
- WRDS-focused scripts assume a valid `WRDS_ID` and working authentication.
- Some scripts write temporary Parquet files under `/tmp`.
- Output files such as `*.out` are not part of the benchmark definitions and
  can be kept elsewhere or ignored.
