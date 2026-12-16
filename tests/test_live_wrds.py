"""Read-only checks against WRDS. No subscription to a particular dataset is needed."""
import pyarrow.parquet as pq
import pytest

from db2pq import UpdateResult, wrds_update_pq
from db2pq._settings import noninteractive_mode


pytestmark = pytest.mark.wrds


@noninteractive_mode()
def test_wrds_catalog_export(data_dir, inspect_export):
    # PostgreSQL's type catalog is small and independent of the user's subscriptions.
    result = wrds_update_pq(
        "pg_type",
        "pg_catalog",
        data_dir=data_dir,
        alt_table_name="sample_types",
        engine="adbc",
        keep="^typname$",
        col_types={"typname": "text"},
        where="typname IN ('int4', 'text')",
        force=True,
    )

    path = data_dir / "pg_catalog" / "sample_types.parquet"
    assert result == UpdateResult("written", str(path))
    assert sorted(pq.read_table(path)["typname"].to_pylist()) == ["int4", "text"]
    row = inspect_export("pg_catalog", "sample_types")
    assert (row["n_rows"], row["n_columns"]) == (2, 1)


def test_cli_update_wrds_catalog(monkeypatch, data_dir, capsys):
    import json
    from db2pq._cli import main

    monkeypatch.setenv("DB2PQ_ENGINE", "adbc")
    assert main(["update", "pg_catalog.pg_type", "--force", "--obs", "2",
                 "--keep", "^typname$", "--col-type", "typname=text",
                 "--data-dir", str(data_dir), "--alt-table-name", "cli_types", "--json"]) == 0
    row, = json.loads(capsys.readouterr().out)["tables"]
    path = data_dir / "pg_catalog" / "cli_types.parquet"
    assert row["status"] == "written" and row["path"] == str(path)
    table = pq.read_table(path)
    assert table.column_names == ["typname"] and table.num_rows == 2
