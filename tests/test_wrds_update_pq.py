from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from db2pq import UpdateResult, wrds_update_pq


SOURCE_COMMENT = "WRDS table (Updated 2026-04-01)"


@pytest.fixture
def wrds(monkeypatch):
    """Simulate WRDS and leave the date comparison and Parquet writer intact."""
    source = SimpleNamespace(
        exists=Mock(return_value=True),
        comment=Mock(return_value=SOURCE_COMMENT),
        read=Mock(),
    )
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id: "alice")
    monkeypatch.setattr("db2pq.credentials.ensure_pg_access", lambda **kwargs: None)
    monkeypatch.setattr("db2pq.postgres.comments.get_wrds_conn", lambda wrds_id: nullcontext())
    monkeypatch.setattr("db2pq.postgres.introspect.table_exists", source.exists)
    monkeypatch.setattr("db2pq.postgres.comments.get_wrds_comment", source.comment)
    monkeypatch.setattr("db2pq.postgres.comments.get_pg_comment", lambda **kwargs: SOURCE_COMMENT)
    monkeypatch.setattr("db2pq.postgres.duckdb_pg.read_postgres_table", source.read)
    return source


@pytest.mark.parametrize(
    "use_sas, comment",
    [(False, SOURCE_COMMENT), (True, "Last modified: 04/02/2026 09:30:00")],
)
def test_written_then_up_to_date(wrds, tmp_path, use_sas, comment):
    path = tmp_path / "crsp" / "sample.parquet"
    table = pa.table({"id": [1, 2]})
    wrds.comment.return_value = comment
    wrds.read.return_value = SimpleNamespace(to_pyarrow_batches=table.to_batches)
    options = dict(data_dir=tmp_path, alt_table_name="sample", engine="duckdb", use_sas=use_sas)

    result = wrds_update_pq("dsi", "crsp", **options)
    assert result == UpdateResult("written", str(path))
    assert pq.read_table(path)["id"].to_pylist() == [1, 2]
    assert pq.read_metadata(path).metadata[b"last_modified"] == comment.encode()
    wrds.exists.assert_called_once()
    assert wrds.read.call_args.kwargs["user"] == "alice"
    assert wrds.read.call_args.kwargs["table_name"] == "dsi"

    result = wrds_update_pq("dsi", "crsp", **options)
    assert result == UpdateResult("up_to_date")
    wrds.read.assert_called_once()


def test_missing_table_skips_metadata_and_export_even_when_forced(wrds, tmp_path):
    wrds.exists.return_value = False

    result = wrds_update_pq("dsi", "crsp", data_dir=tmp_path, force=True)

    assert result == UpdateResult("missing_table")
    wrds.comment.assert_not_called()
    wrds.read.assert_not_called()


@pytest.mark.parametrize("comment", [None, "undated"])
def test_unknown_source_date_skips_export(wrds, tmp_path, comment):
    wrds.comment.return_value = comment

    result = wrds_update_pq("dsi", "crsp", data_dir=tmp_path)

    assert result == UpdateResult("unknown_source_date")
    wrds.read.assert_not_called()


@pytest.mark.parametrize("force, comment", [(False, SOURCE_COMMENT), (True, None)])
def test_no_rows_preserves_existing_file(wrds, tmp_path, force, comment):
    path = tmp_path / "crsp" / "dsi.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": [1]}), path)
    original = path.read_bytes()
    wrds.comment.return_value = comment
    wrds.read.return_value = SimpleNamespace(to_pyarrow_batches=lambda: [])

    result = wrds_update_pq("dsi", "crsp", data_dir=tmp_path, engine="duckdb", force=force)

    assert result == UpdateResult("no_rows")
    wrds.read.assert_called_once()
    assert path.read_bytes() == original


def test_wrds_update_does_not_mask_query_errors(wrds, tmp_path):
    wrds.read.side_effect = PermissionError("access denied")
    with pytest.raises(PermissionError, match="access denied"):
        wrds_update_pq("dsi", "crsp", data_dir=tmp_path, engine="duckdb")
