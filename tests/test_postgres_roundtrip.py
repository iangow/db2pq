"""Use one writable PostgreSQL database, without any preloaded datasets."""
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import uuid4

import pyarrow.parquet as pq
import pytest
from psycopg import sql

from db2pq import UpdateResult, pg_update_pq, pq_to_pg, wrds_update_pq
from db2pq.files.parquet import get_modified_pq
from db2pq.postgres.comments import get_pg_comment_conn


COMMENT = "Round trip (Updated 2026-04-01)"
ROWS = [
    (1, "café", Decimal("-123.4500"), date(2024, 2, 29),
     datetime(2024, 2, 29, 23, 59, 59, 123456, tzinfo=timezone.utc), True),
    (2, "", Decimal("0.0001"), None, None, False),
    (2, "", Decimal("0.0001"), None, None, False),
    (2**53 + 1, None, None, None, None, None),
]


@pytest.fixture
def source_table(src_pg_conn):
    # The export and import open separate connections, so a TEMP table
    # would be invisible to them. Commit only the test's own objects.
    name = f"db2pq_test_{uuid4().hex}"
    source = sql.Identifier("public", name)
    copy = sql.Identifier("public", name + "_copy")
    with src_pg_conn.cursor() as cur:
        cur.execute(sql.SQL("""
            CREATE TABLE {} (
                id bigint, label text, amount numeric(18,4), day date,
                observed_at timestamptz, flag boolean
            )
        """).format(source))
        insert = sql.SQL("INSERT INTO {} VALUES (%s, %s, %s, %s, %s, %s)").format(source)
        cur.executemany(insert, ROWS)
    src_pg_conn.commit()
    try:
        yield name
    finally:
        src_pg_conn.rollback()
        src_pg_conn.execute(sql.SQL("DROP TABLE IF EXISTS {}, {}").format(copy, source))
        src_pg_conn.commit()


def _set_comment(conn, table, comment):
    conn.execute(sql.SQL("COMMENT ON TABLE {} IS {}").format(
        sql.Identifier("public", table), sql.Literal(comment)
    ))
    conn.commit()


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_postgres_parquet_postgres(
    src_pg_conn, pg_test_config, source_table, data_dir, engine, inspect_export
):
    _set_comment(src_pg_conn, source_table, COMMENT)
    options = dict(
        user=pg_test_config["src_user"],
        host=pg_test_config["src_host"],
        database=pg_test_config["src_db"],
        port=pg_test_config["src_port"],
        data_dir=data_dir,
        engine=engine,
    )
    path = pg_update_pq(source_table, "public", numeric_mode="decimal", **options)
    assert get_modified_pq(path) == COMMENT
    table = pq.read_table(path).sort_by("id")
    assert table.column_names == ["id", "label", "amount", "day", "observed_at", "flag"]
    assert [tuple(row.values()) for row in table.to_pylist()] == ROWS
    row = inspect_export("public", source_table)
    assert (row["n_rows"], row["n_columns"]) == table.shape
    assert row["last_modified"] == COMMENT

    copy = source_table + "_copy"
    assert pq_to_pg(source_table, "public", alt_table_name=copy, create_roles=False, **options)
    query = sql.SQL("SELECT * FROM {} ORDER BY id").format(sql.Identifier("public", copy))
    assert src_pg_conn.execute(query).fetchall() == ROWS
    assert get_pg_comment_conn(src_pg_conn, schema="public", table_name=copy) == COMMENT


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_numeric_casts_follow_column_selection(
    src_pg_conn, pg_test_config, source_table, data_dir, engine
):
    _set_comment(src_pg_conn, source_table, COMMENT)
    path = pg_update_pq(
        source_table, "public", data_dir=data_dir, engine=engine,
        user=pg_test_config["src_user"], host=pg_test_config["src_host"],
        database=pg_test_config["src_db"], port=pg_test_config["src_port"],
        drop="^amount$", numeric_mode="text", col_types={"id": "float64"},
    )
    schema = pq.read_schema(path)
    assert "amount" not in schema.names
    assert str(schema.field("id").type) == "double"


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_update_outcomes_on_postgres(
    monkeypatch, src_pg_conn, pg_test_config, source_table, data_dir, engine
):
    # Redirect only the WRDS endpoint and identity. Table discovery, comments,
    # date comparisons, SQL execution and Parquet I/O are real.
    import db2pq.postgres.wrds as wrds

    monkeypatch.setattr(wrds, "WRDS_HOST", pg_test_config["src_host"])
    monkeypatch.setattr(wrds, "WRDS_PORT", pg_test_config["src_port"])
    monkeypatch.setattr(wrds, "WRDS_DB", pg_test_config["src_db"])
    monkeypatch.setattr(
        "db2pq.credentials.ensure_wrds_access", lambda wrds_id: pg_test_config["src_user"]
    )

    def update(table=source_table, **kwargs):
        return wrds_update_pq(table, "public", data_dir=data_dir, engine=engine, **kwargs)

    assert update(source_table + "_missing") == UpdateResult("missing_table")
    assert update() == UpdateResult("unknown_source_date")
    _set_comment(src_pg_conn, source_table, COMMENT)
    result = update()
    path = data_dir / "public" / f"{source_table}.parquet"
    assert result == UpdateResult("written", str(path))
    assert pq.read_table(path).num_rows == len(ROWS)
    original = path.read_bytes()
    assert update() == UpdateResult("up_to_date")
    assert update(force=True, where="id < 0") == UpdateResult("no_rows")
    assert path.read_bytes() == original

    _set_comment(src_pg_conn, source_table, "Round trip (Updated 2026-04-02)")
    assert update(where="id = 1") == result
    assert pq.read_table(path)["id"].to_pylist() == [1]


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_update_cli_postgres(
    monkeypatch, src_pg_conn, pg_test_config, source_table, data_dir, engine, capsys
):
    import json
    from db2pq._cli import main

    monkeypatch.setenv("PGUSER", pg_test_config["src_user"])
    monkeypatch.setenv("PGHOST", pg_test_config["src_host"])
    monkeypatch.setenv("PGPORT", str(pg_test_config["src_port"]))
    monkeypatch.chdir(data_dir.parent)
    (data_dir.parent / ".env").write_text(
        f"DATA_DIR={data_dir}\nDB2PQ_ENGINE={engine}\nDB2PQ_ARCHIVE=1\n", encoding="utf-8"
    )
    monkeypatch.setenv("DATA_DIR", str(data_dir.parent / "wrong"))
    monkeypatch.setattr("db2pq.wrds_update_pq", lambda *a, **kw: pytest.fail("unexpected WRDS call"))

    def run(*args, code=0):
        assert main(["update", "--database", pg_test_config["src_db"], *args, "--json"]) == code
        return json.loads(capsys.readouterr().out)["tables"]

    name = "public." + source_table
    missing, undated = run(name + "_missing", name, code=1)
    assert (missing["status"], undated["status"]) == ("missing_table", "unknown_source_date")
    _set_comment(src_pg_conn, source_table, COMMENT)
    written, = run(name)
    assert written["status"] == "written"
    assert run(name)[0]["status"] == "up_to_date"
    path = data_dir / "public" / f"{source_table}.parquet"
    original = path.read_bytes()
    sample, = run(name, "--obs", "2", "--keep", "^(id|label|amount)$", "--drop", "^amount$",
                  "--col-type", "id=string", "--alt-table-name", "sample")
    table = pq.read_table(sample["path"])
    assert table.column_names == ["id", "label"] and table.num_rows == 2
    assert all(isinstance(v, str) for v in table["id"].to_pylist())
    floats, = run(name, "--keep", "^amount$", "--col-type", "amount=float64",
                  "--alt-table-name", "floats")
    assert str(pq.read_schema(floats["path"]).field("amount").type) == "double"
    assert path.read_bytes() == original
    archive = path.parent / "archive"
    assert not archive.exists()
    for flags, count in [((), 1), (("--no-archive",), 1), (("--archive",), 2)]:
        assert run(name, "--force", *flags)[0]["status"] == "written"
        assert len(list(archive.rglob("*.parquet"))) == count
    assert next(archive.glob("*.parquet")).read_bytes() == original
