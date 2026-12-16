from __future__ import annotations

from unittest.mock import patch

import pytest


def test_wrds_pg_to_pq_bootstraps_wrds_access(monkeypatch):
    import db2pq.core as core

    class DummyConn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    captured = {}

    monkeypatch.setattr(core, "db_to_pq", lambda *args, **kwargs: kwargs)
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id=None: "alice")
    monkeypatch.setattr("db2pq.postgres.comments.get_pg_conn", lambda uri: DummyConn())
    monkeypatch.setattr("db2pq.postgres.introspect.table_exists", lambda conn, schema, table: True)

    result = core.wrds_pg_to_pq("dsi", "crsp")

    assert result["user"] == "alice"
    assert result["host"] == "wrds-pgdata.wharton.upenn.edu"
    assert result["database"] == "wrds"
    assert result["port"] == 9737


def test_wrds_pg_to_pq_returns_none_when_source_table_missing(monkeypatch, capsys):
    import db2pq.core as core

    class DummyConn:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", lambda wrds_id=None: "alice")
    monkeypatch.setattr("db2pq.postgres.comments.get_pg_conn", lambda uri: DummyConn())
    monkeypatch.setattr("db2pq.postgres.introspect.table_exists", lambda conn, schema, table: False)
    monkeypatch.setattr(core, "db_to_pq", lambda *args, **kwargs: "unexpected")

    assert core.wrds_pg_to_pq("mcti_corr", "crsp") is None
    out = capsys.readouterr().out
    assert "Table with name mcti_corr does not exist." in out


@patch.dict("os.environ")
def test_noninteractive_applies_on_first_call_from_dotenv(monkeypatch, tmp_path):
    from db2pq import wrds_update_pq

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "unused"))
    monkeypatch.setenv("WRDS_PASSWORD", "")
    (tmp_path / ".env").write_text("DB2PQ_NONINTERACTIVE=1\n", encoding="utf-8")

    def fail(*args, **kwargs):
        pytest.fail("unexpected prompt or connection")

    monkeypatch.setattr("getpass.getpass", fail)
    monkeypatch.setattr("psycopg.connect", fail)
    monkeypatch.delenv("DB2PQ_NONINTERACTIVE", raising=False)
    with pytest.raises(ValueError, match="No WRDS password"):
        wrds_update_pq("dsi", "crsp", wrds_id="alice", data_dir=tmp_path)
    assert not (tmp_path / "crsp").exists()
