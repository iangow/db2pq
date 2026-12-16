"""Compare Polars database scans with a small db2pq export from WRDS."""

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import polars as pl

from db2pq import pq_check, pq_last_modified, wrds_pg_to_pq
from db2pq.credentials import ensure_wrds_access, get_wrds_conninfo


def compare(root: Path) -> None:
    user = ensure_wrds_access(interactive=False)
    uri = get_wrds_conninfo(user)
    reference = wrds_pg_to_pq(
        "factors_monthly", "ff", wrds_id=user, data_dir=root / "reference",
        engine="duckdb", threads=1,
    )
    if not reference:
        raise RuntimeError("Could not export ff.factors_monthly.")
    comment = pq_last_modified(file_name=reference)
    expected = pl.read_parquet(reference).sort("date")
    start_date = date(2020, 1, 1)
    subset = expected.filter(pl.col("date") >= start_date).select("date", "mktrf")

    for driver in ("psycopg", "adbc"):
        for name, source, target in [
            ("table", "ff.factors_monthly", expected),
            ("query", "SELECT date, mktrf, rf FROM ff.factors_monthly", subset),
        ]:
            directory = root / driver / name
            path = directory / "ff" / "factors_monthly.parquet"
            start = perf_counter()
            scan = pl.scan_database(
                source, uri, driver=driver, partition_on=None, max_connections=1
            )
            if name == "query":
                scan = scan.filter(pl.col("date") >= start_date).select("date", "mktrf")
            scan.sink_parquet(path, mkdir=True, metadata={"last_modified": comment})
            elapsed = perf_counter() - start

            result = pq_check("ff.factors_monthly", data_dir=directory)
            assert result["ok"] and result["tables"][0]["n_rows"] == target.height
            assert result["tables"][0]["last_modified"] == comment
            assert pq_last_modified(file_name=path) == comment
            actual = pl.read_parquet(path).sort("date")
            # Compare native decimals before checking for precision/scale changes.
            assert actual.columns == target.columns and actual.rows() == target.rows()
            differences = {
                col: (target.schema[col], actual.schema[col])
                for col in target.columns if actual.schema[col] != target.schema[col]
            }
            print(f"{driver} {name} {actual.shape} {elapsed:.2f}s, "
                  f"values match, type differences {differences}")


if __name__ == "__main__":
    with TemporaryDirectory() as scratch:
        compare(Path(scratch))
