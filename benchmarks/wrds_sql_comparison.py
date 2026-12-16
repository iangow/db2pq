"""Compare SQL-to-Parquet paths on two bounded, read-only WRDS queries."""

from concurrent.futures import ProcessPoolExecutor
from decimal import Decimal
import json
import multiprocessing
import os
from pathlib import Path
import resource
import sys
from tempfile import TemporaryDirectory
from time import perf_counter


QUERIES = {
    "daily": """
        SELECT date, mktrf, smb, hml, rf AS risk_free, mktrf + rf AS mkt
        FROM ff.factors_daily
        WHERE date >= DATE '2010-01-01'
        ORDER BY date
    """,
    "dsf": """
        SELECT permno, date, prc::double precision AS prc,
               ret::double precision AS ret, vol::double precision AS vol
        FROM crsp.dsf
        WHERE date >= DATE '2023-01-01' AND date < DATE '2023-03-01'
        ORDER BY date, permno LIMIT 250000
    """,
}
METHODS = ("duckdb", "pl-psycopg", "adbc", "pl-adbc")
ROW_GROUP_SIZE = 100_000


def export(method, case, root):
    from db2pq import wrds_sql_to_pq
    from db2pq.credentials import ensure_wrds_access, get_wrds_conninfo

    sql = QUERIES[case]
    # Import the main libraries before starting the clock.
    if method.startswith("pl-"):
        import polars as pl

        driver = "psycopg"
        if method == "pl-adbc":
            import adbc_driver_postgresql

            # Use the same native driver as db2pq, even with a system install.
            folder = Path(adbc_driver_postgresql.__file__).parent
            driver = str(next(folder.glob("libadbc_driver_postgresql.*")))
    else:
        import pyarrow.parquet  # noqa: F401

        if method == "duckdb":
            import duckdb  # noqa: F401
        else:
            import adbc_driver_postgresql.dbapi  # noqa: F401

    start = perf_counter()
    if method.startswith("pl-"):
        uri = get_wrds_conninfo(ensure_wrds_access(interactive=False))
        directory = root / method
        directory.mkdir(exist_ok=True)
        path = directory / f"{case}.parquet"
        tmp = directory / f".temp_{case}.parquet"
        scan = pl.scan_database(
            sql,
            uri,
            source_type="query",
            driver=driver,
            partition_on=None,
            max_connections=1,
            pushdown=False,
        )
        scan.sink_parquet(tmp, compression="snappy", row_group_size=ROW_GROUP_SIZE)
        tmp.replace(path)
    else:
        path = wrds_sql_to_pq(
            sql,
            case,
            method,
            engine=method,
            data_dir=root,
            row_group_size=ROW_GROUP_SIZE,
            threads=3,
        )
    elapsed = perf_counter() - start
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    mib = peak / (1024**2 if sys.platform == "darwin" else 1024)
    return Path(path), round(elapsed, 3), round(mib, 1)


def validate(path, columns, rows):
    import pyarrow.parquet as pq

    table = pq.read_table(path)
    assert table.column_names == columns and table.num_rows == len(rows)
    for i, column in enumerate(table.columns):
        for value, row in zip(column.to_pylist(), rows):
            if value != row[i]:
                # Check decimal spellings separately from the physical types.
                assert isinstance(row[i], Decimal) and Decimal(str(value)) == row[i], columns[i]
    return [str(field.type) for field in table.schema]


def compare(cases=("daily", "dsf"), methods=METHODS, trials=2, calls=1):
    """Start a fresh process per trial and method. Increase calls to test reuse."""
    import psycopg
    from db2pq.credentials import ensure_wrds_access, get_wrds_conninfo

    os.environ.update(
        DB2PQ_NONINTERACTIVE="1",
        PGSSLMODE="require",
        POLARS_MAX_THREADS="3",
        PGOPTIONS="-c default_transaction_read_only=on -c statement_timeout=120000",
    )
    uri = get_wrds_conninfo(ensure_wrds_access(interactive=False))
    ctx = multiprocessing.get_context("spawn")
    for case in cases:
        with psycopg.connect(uri) as conn:
            cursor = conn.execute(QUERIES[case])
            columns = [field.name for field in cursor.description]
            rows = cursor.fetchall()
            assert rows

        for trial in range(trials):
            for method in methods if trial % 2 == 0 else methods[::-1]:
                with (
                    TemporaryDirectory() as tmp,
                    ProcessPoolExecutor(1, mp_context=ctx) as pool,
                ):
                    for call in range(calls):
                        path, seconds, peak = pool.submit(
                            export, method, case, Path(tmp)
                        ).result()
                        types = validate(path, columns, rows)
                        print(
                            json.dumps(
                                {
                                    "method": method,
                                    "case": case,
                                    "trial": trial + 1,
                                    "call": call + 1,
                                    "seconds": seconds,
                                    "peak_mib": peak,
                                    "rows": len(rows),
                                    "types": types,
                                    "values": "match",
                                }
                            ),
                            flush=True,
                        )
                        path.unlink()


if __name__ == "__main__":
    compare()
