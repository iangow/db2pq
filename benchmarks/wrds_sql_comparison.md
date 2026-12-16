# SQL to Parquet on WRDS

On 15 December 2026, DuckDB had the fastest first export of the four paths
tested on WRDS and used the least client memory. Direct ADBC benefited
from reusing the database handle. Polars looks most promising here for
building queries with expressions.

## What runs where

[`wrds_sql_to_pq()`](../db2pq/core.py) sends the supplied SQL to WRDS
PostgreSQL. The `schema` and `table_name` arguments determine the output
location. The SQL itself specifies the source tables.

- [DuckDB](../db2pq/postgres/duckdb_pg.py) attaches the PostgreSQL
  database, passes the SQL through `postgres_query()` and exposes the
  result as an Arrow reader with a 100,000-row batch target.
- [ADBC](../db2pq/postgres/adbc.py) executes the SQL through its
  PostgreSQL cursor and returns an Arrow reader via `fetch_record_batch()`.
  The package caches a database handle in the Python process and opens a
  connection for each call.

Both paths feed the [same PyArrow writer](../db2pq/files/parquet.py).
It normalizes timestamps to UTC and buffers batches until it reaches
the row group target or about 256 MiB of batch data. The process can
use more memory than this threshold. The SQL helper promotes a temporary
file after a successful, nonempty export.

[`ibis_to_pq()`](../db2pq/ibis.py) compiles a PostgreSQL-backed Ibis
expression into SQL and uses those same readers and writer. Only users
who want this interface need the `ibis` extra.

## Live WRDS tests

The [benchmark](wrds_sql_comparison.py) uses identical, ordered SQL for
each path. The daily query selects six columns from `ff.factors_daily`
from 2010 onward, including a calculated market return. The CRSP query
selects five columns from `crsp.dsf` in January and February 2023 and
casts price, return and volume to double precision.

| Export path | Daily factors, 4,233 rows | CRSP, 250,000 rows | CRSP peak RSS |
|---|---:|---:|---:|
| db2pq with DuckDB | 0.68 s | 1.46 s | 110 MiB |
| Polars with psycopg | 3.05 s | 4.27 s | 166 MiB |
| db2pq with ADBC | 18.88 s | 17.36 s | 1,171 MiB |
| Polars with ADBC | 35.17 s | 34.20 s | 1,229 MiB |

Each figure is the mean of two fresh processes, reversing method order
on the second pass. Times include connecting, executing SQL, transferring
data and writing Snappy Parquet with a 100,000-row group target. They
exclude the main library imports and validation. Peak RSS covers the
export process, including imports. Polars ran one unpartitioned query
with one connection and SQL rewriting disabled. Some runs overlapped
the local experiment below. These small samples include startup costs
and network variation, so they offer limited evidence on sustained WRDS
throughput.

### Repeated exports in one Python session

In a separate run each method started in a new process and then repeated
the daily factors export within that process. Direct ADBC benefited most
from reuse. Polars with the same ADBC driver still incurred a large cost
on each call.

| Export path | First call | Second call |
|---|---:|---:|
| db2pq with DuckDB | 0.67 s | 0.61 s |
| Polars with psycopg | 2.69 s | 4.00 s |
| db2pq with ADBC | 15.90 s | 0.42 s |
| Polars with ADBC | 33.80 s | 32.99 s |

The three fastest methods on the first daily export also ran three
consecutive CRSP exports apiece. Direct ADBC had the fastest second
and third calls, although its initial cost left DuckDB well ahead
over all three calls together.

| Export path | First call | Second call | Third call |
|---|---:|---:|---:|
| db2pq with DuckDB | 1.40 s | 1.40 s | 1.38 s |
| Polars with psycopg | 3.88 s | 4.35 s | 4.32 s |
| db2pq with ADBC | 16.45 s | 1.09 s | 1.25 s |

### Data types and values

The CRSP exports matched psycopg on every value, and all four had the
same Arrow types. The daily values agreed when comparing the decimal
spelling of each result to PostgreSQL. Their physical representations
differed.

- DuckDB retained the declared decimal types and returned `mktrf + rf`
  as a double. PostgreSQL supplied no precision or scale for the sum.
  With `(mktrf + rf)::numeric(10,6) AS mkt`, the file contained
  `decimal(10,6)` and every value matched the original PostgreSQL
  result exactly.
- Polars with psycopg retained the declared decimals and used
  `decimal(38,9)` for the sum. Polars with ADBC used `decimal(38,9)`
  for all five numeric columns.
- Direct ADBC returned PostgreSQL numeric extension values backed by
  strings. The SQL helper lacks the table exporter's `numeric_mode`
  conversion.

In a separate test of the [Ibis example](../docs/pg-to-pq.qmd),
Polars pushed the date filter and column selection to PostgreSQL and
computed the sum locally as `decimal(38,6)`. All 4,233 rows matched the
PostgreSQL decimals exactly, both with `sink_parquet()` and with
[`collect_batches()`](https://docs.pola.rs/api/python/stable/reference/lazyframe/api/polars.LazyFrame.collect_batches.html)
feeding the existing db2pq Arrow writer. Ibis compiled the sum into
server-side SQL and produced the same types as the DuckDB SQL export.

This [Polars scan](https://docs.pola.rs/api/python/stable/reference/api/polars.scan_database.html)
reproduces the expression test. Inspect the plan with `explain()` to see
which operations run on PostgreSQL.

```python
from datetime import date

import polars as pl
from db2pq.credentials import ensure_wrds_access, get_wrds_conninfo

uri = get_wrds_conninfo(ensure_wrds_access(interactive=False))
factors = (
    pl.scan_database(
        "ff.factors_daily", uri, driver="psycopg",
        max_connections=1, partition_on=None,
    )
    .filter(pl.col("date") >= date(2010, 1, 1))
    .select("date", "mktrf", "smb", "hml", "rf")
    .rename({"rf": "risk_free"})
    .with_columns(mkt=pl.col("mktrf") + pl.col("risk_free"))
)
print(factors.explain())
```

## Local PostgreSQL tests

These separate tests used local copies to stress row counts and table
width. Each cell gives median seconds and median peak client RSS in MiB
over three processes. Here the timer also included library imports.

| Path | CRSP, 300,000 × 20 | CRSP, 3,000,000 × 20 | Compustat, 30,000 × 949 |
|---|---:|---:|---:|
| db2pq with DuckDB | 0.57 / 142 | 3.38 / 187 | 1.21 / 392 |
| db2pq with ADBC | 0.68 / 154 | 3.61 / 200 | 1.78 / 418 |
| Polars with ADBC | 0.64 / 157 | 3.08 / 238 | 11.17 / 482 |
| Polars with ADBC feeding the db2pq writer | 0.69 / 180 | 3.26 / 246 | 11.64 / 482 |
| Polars with psycopg | 1.11 / 334 | 9.08 / 350 | Stopped |

Each query selected all columns of `crsp.dsf` or `comp.funda` with
`LIMIT`, casting PostgreSQL numeric columns to double precision.
All completed exports matched DuckDB row by row, allowing for Arrow
string offset widths. The monitor stopped the wide psycopg scans at
the 1,600 MiB memory guard. With `batch_size=2048`, both follow-up
runs finished, averaging 12.18 seconds and 556 MiB.

Tests used Python 3.11, DuckDB 1.5.0, PyArrow 23.0.1, psycopg 3.3.3,
PostgreSQL ADBC 1.10.0, Polars 2.2.0 and polars-database 0.1.2 on macOS.
