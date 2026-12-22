from __future__ import annotations

from contextlib import nullcontext
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import db2pq.core as core_mod
from db2pq import wrds_sql_to_pq


class _FakeArrowQuery:
    def __init__(self):
        self.reader = object()
        self.total_rows = None

    def fetch_arrow_reader(self):
        return self.reader


def test_wrds_sql_to_pq_duckdb_uses_repo_layout(monkeypatch, tmp_path):
    calls = {}

    def fake_read_postgres_query(**kwargs):
        calls["query"] = kwargs
        return _FakeArrowQuery()

    def fake_write_record_batch_reader_to_parquet(reader, out_file, **kwargs):
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(b"PAR1")
        calls["write"] = {"reader": reader, "out_file": out_file, **kwargs}
        return True

    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id=None: "alice")
    monkeypatch.setattr("db2pq.config.get_default_engine", lambda: "duckdb")
    monkeypatch.setattr("db2pq.postgres.duckdb_pg.read_postgres_query", fake_read_postgres_query)
    monkeypatch.setattr(
        "db2pq.files.parquet.write_record_batch_reader_to_parquet",
        fake_write_record_batch_reader_to_parquet,
    )

    result = core_mod.wrds_sql_to_pq(
        sql="SELECT * FROM comp.funda WHERE fyear >= 2000",
        table_name="funda",
        schema="comp",
        data_dir=tmp_path,
        alt_table_name="funda_filtered",
        threads=4,
    )

    expected = tmp_path / "comp" / "funda_filtered.parquet"
    expected_tmp = tmp_path / "comp" / ".temp_funda_filtered.parquet"

    assert result == str(expected)
    assert calls["query"]["uri"] == "postgresql://alice@wrds-pgdata.wharton.upenn.edu:9737/wrds"
    assert calls["query"]["sql"] == "SELECT * FROM comp.funda WHERE fyear >= 2000"
    assert calls["query"]["threads"] == 4
    assert calls["write"]["out_file"] == expected_tmp
    assert calls["write"]["progress_label"] == "comp.funda_filtered"


def test_wrds_sql_to_pq_adbc_dispatches_to_shared_export(monkeypatch, tmp_path):
    calls = {}

    def fake_export_postgres_query_via_adbc(**kwargs):
        calls["adbc"] = kwargs
        out_file = kwargs["out_file"]
        out_file.write_bytes(b"PAR1")
        return str(out_file)

    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id=None: "alice")
    monkeypatch.setattr("db2pq.config.get_default_engine", lambda: "adbc")
    monkeypatch.setattr(
        "db2pq.postgres.adbc.export_postgres_query_via_adbc",
        fake_export_postgres_query_via_adbc,
    )

    result = core_mod.wrds_sql_to_pq(
        sql="SELECT gvkey FROM comp.funda",
        table_name="funda",
        schema="comp",
        data_dir=tmp_path,
        adbc_use_copy=True,
        adbc_batch_size_hint_bytes=2048,
    )

    expected = tmp_path / "comp" / "funda.parquet"
    expected_tmp = tmp_path / "comp" / ".temp_funda.parquet"

    assert result == str(expected)
    assert calls["adbc"]["uri"] == "postgresql://alice@wrds-pgdata.wharton.upenn.edu:9737/wrds"
    assert calls["adbc"]["sql"] == "SELECT gvkey FROM comp.funda"
    assert calls["adbc"]["out_file"] == expected_tmp
    assert calls["adbc"]["adbc_use_copy"] is True
    assert calls["adbc"]["adbc_batch_size_hint_bytes"] == 2048


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
@pytest.mark.parametrize("alt_table_name", [None, "filtered"])
def test_skip_existing_returns_path_before_wrds_access(
    monkeypatch, tmp_path, engine, alt_table_name
):
    path = tmp_path / "sample" / f"{alt_table_name or 'prices'}.parquet"
    path.parent.mkdir()
    path.write_bytes(b"original")
    access = Mock(side_effect=AssertionError("unexpected WRDS access"))
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", access)

    result = wrds_sql_to_pq(
        "SELECT 1",
        "prices",
        "sample",
        data_dir=tmp_path,
        alt_table_name=alt_table_name,
        engine=engine,
        archive=True,
        skip_existing=True,
    )

    assert result == str(path)
    access.assert_not_called()
    assert path.read_bytes() == b"original"
    assert list(path.parent.iterdir()) == [path]


def test_skip_existing_uses_final_name_and_default_still_replaces(monkeypatch, tmp_path):
    folder = tmp_path / "sample"
    folder.mkdir()
    original = folder / "prices.parquet"
    original.write_bytes(b"original")
    path = folder / "filtered.parquet"
    (folder / ".temp_filtered.parquet").write_bytes(b"partial")

    def export(**kwargs):
        kwargs["out_file"].write_bytes(b"new")
        return str(kwargs["out_file"])

    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id: "alice")
    monkeypatch.setattr("db2pq.postgres.adbc.export_postgres_query_via_adbc", export)
    options = dict(data_dir=tmp_path, alt_table_name="filtered", engine="adbc")
    assert wrds_sql_to_pq(
        "SELECT 1", "prices", "sample", skip_existing=True, **options
    ) == str(path)
    assert path.read_bytes() == b"new"
    assert original.read_bytes() == b"original"

    path.write_bytes(b"old")
    assert wrds_sql_to_pq("SELECT 1", "prices", "sample", **options) == str(path)
    assert path.read_bytes() == b"new"


@pytest.fixture
def wrds_source(monkeypatch):
    """Simulate the WRDS comment and data, using the real Parquet writers."""
    comment = Mock(return_value="Prices (Updated 2026-04-01)")
    read = Mock(side_effect=lambda: pa.table({"id": [1, 2]}).to_reader())
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id: "alice")
    monkeypatch.setattr("db2pq.postgres.comments.get_wrds_comment", comment)

    query = Mock()
    query.total_rows = None
    query.fetch_arrow_reader = read
    monkeypatch.setattr("db2pq.postgres.duckdb_pg.read_postgres_query", lambda **kw: query)

    cursor = Mock()
    cursor.fetch_record_batch = read
    connection = Mock()
    connection.cursor.return_value = nullcontext(cursor)
    monkeypatch.setattr("db2pq.postgres.adbc._require_adbc_driver", lambda: None)
    monkeypatch.setattr("db2pq.postgres.adbc._adbc_connection", lambda uri: nullcontext(connection))
    return comment, read


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_update_from_checks_one_named_source_and_preserves_archives(
    wrds_source, tmp_path, engine
):
    comment, read = wrds_source
    target = tmp_path / "analysis" / "filtered.parquet"
    options = dict(
        data_dir=tmp_path,
        engine=engine,
        update_from="market.prices",
        alt_table_name="filtered",
        archive=True,
    )

    def export():
        return wrds_sql_to_pq("SELECT id FROM market.prices", "sample", "analysis", **options)

    assert export() == str(target)
    comment.assert_called_once_with(table_name="prices", schema="market", wrds_id="alice")
    first = target.read_bytes()
    assert pq.read_metadata(target).metadata[b"last_modified"] == comment.return_value.encode()

    assert export() == str(target)
    comment.return_value = "Prices (Updated 2026-03-31)"
    assert export() == str(target)
    assert read.call_count == 1
    assert not (target.parent / "archive").exists()

    comment.return_value = "Prices (Updated 2026-04-02)"
    assert export() == str(target)
    assert comment.call_count == 4
    assert read.call_count == 2
    assert pq.read_metadata(target).metadata[b"last_modified"] == comment.return_value.encode()
    archived, = (target.parent / "archive").glob("filtered_*.parquet")
    assert archived.read_bytes() == first


def test_update_from_initializes_undated_file_once(wrds_source, tmp_path):
    comment, read = wrds_source
    path = tmp_path / "sample" / "prices.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": [0]}), path)

    for _ in range(2):
        result = wrds_sql_to_pq(
            "SELECT 1", "prices", "sample", update_from="market.prices", data_dir=tmp_path
        )
        assert result == str(path)

    assert read.call_count == 1
    assert pq.read_metadata(path).metadata[b"last_modified"] == comment.return_value.encode()


@pytest.mark.parametrize("unknown", [None, "undated"])
def test_update_from_unknown_source_date_leaves_file_intact(wrds_source, tmp_path, unknown):
    comment, read = wrds_source
    comment.return_value = unknown
    path = tmp_path / "sample" / "prices.parquet"
    path.parent.mkdir()
    path.write_bytes(b"original")

    with pytest.raises(ValueError, match="update date for market.prices"):
        wrds_sql_to_pq(
            "SELECT 1", "prices", "sample", data_dir=tmp_path, update_from="market.prices"
        )

    read.assert_not_called()
    assert path.read_bytes() == b"original"


@pytest.mark.parametrize("engine", ["duckdb", "adbc"])
def test_update_from_empty_query_preserves_old_vintage(wrds_source, tmp_path, engine):
    comment, read = wrds_source
    path = tmp_path / "sample" / "prices.parquet"
    options = dict(
        data_dir=tmp_path, update_from="market.prices", archive=True, engine=engine
    )
    wrds_sql_to_pq("SELECT 1", "prices", "sample", **options)
    original = path.read_bytes()
    comment.return_value = "Prices (Updated 2026-04-02)"
    read.side_effect = lambda: pa.table({"id": []}).to_reader()
    assert wrds_sql_to_pq("SELECT 1", "prices", "sample", **options) is None
    assert path.read_bytes() == original
    assert not (path.parent / "archive").exists()


@pytest.mark.parametrize(
    "options",
    [
        {"update_from": "prices"},
        {"update_from": "one.two.three"},
        {"update_from": ""},
        {"update_from": ".prices"},
        {"update_from": "market."},
        {"update_from": ["market.prices"]},
        {"update_from": "market.prices", "modified": "explicit"},
        {"update_from": "market.prices", "skip_existing": True},
    ],
)
def test_invalid_update_options_fail_before_wrds_access(monkeypatch, tmp_path, options):
    access = Mock(side_effect=AssertionError("unexpected WRDS access"))
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", access)
    with pytest.raises(ValueError, match="update_from"):
        wrds_sql_to_pq("SELECT 1", "prices", "sample", data_dir=tmp_path, **options)
    access.assert_not_called()
