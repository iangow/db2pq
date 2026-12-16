from __future__ import annotations

import os
from unittest.mock import patch

import pytest

from db2pq import config
from db2pq.core import _resolve_numeric_mode
from db2pq.credentials import is_interactive, resolve_connection_target
from db2pq.files.paths import resolve_data_dir
from db2pq.inventory import data_dir_info
from db2pq.postgres._defaults import resolve_pg_connection
from db2pq.postgres.comments import get_pg_conn
from db2pq.postgres.wrds import resolve_wrds_id


@patch.dict("os.environ", clear=True)
def test_resolve_pg_connection_loads_dotenv(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "PGUSER=alice\nPGDATABASE=research\nPGHOST=db.example.com\nPGPORT=6543\n",
        encoding="utf-8",
    )
    assert resolve_pg_connection() == ("alice", "db.example.com", "research", 6543)


@patch.dict("os.environ", clear=True)
def test_project_defaults_override_shell_without_leaking(monkeypatch, tmp_path):
    nested = tmp_path / "project" / "scripts"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    os.environ.update(
        WRDS_ID="shell_user", DATA_DIR="shell_data", DB2PQ_ENGINE="duckdb",
        PGUSER="shell_db_user", PGHOST="db.example.com", PGPORT="5432",
        DB2PQ_NONINTERACTIVE="0",
    )
    monkeypatch.setattr(config, "_SESSION_DEFAULT_ENGINE", None)
    (nested.parent / ".env").write_text(
        "WRDS_USER=project_user\nDATA_DIR=project_data\nDB2PQ_ENGINE=adbc\n"
        "PGUSER=local_user\nPGPORT=6543\nDB2PQ_NONINTERACTIVE=1\nOTHER=local\n"
    )
    assert resolve_wrds_id() == "project_user"
    assert data_dir_info()["data_dir"] == "project_data"
    assert str(resolve_data_dir()) == "project_data"
    assert resolve_pg_connection() == ("local_user", "db.example.com", "local_user", 6543)
    assert resolve_connection_target().port == "6543"
    assert not is_interactive()
    assert config.get_default_engine() == "adbc"
    assert resolve_wrds_id("explicit") == "explicit"
    assert data_dir_info("custom")["data_dir"] == "custom"
    assert resolve_pg_connection(port=7777)[3] == 7777
    assert resolve_connection_target(port="7777").port == "7777"
    assert is_interactive(True)
    config.set_default_engine("duckdb")
    assert config.get_default_engine() == "duckdb"
    assert "OTHER" not in os.environ

    # A closer file takes over immediately. Omitted keys fall back to the shell.
    (nested / ".env").write_text("WRDS_ID=nearby\nWRDS_USER=alias\n")
    assert resolve_wrds_id() == "nearby"
    assert data_dir_info()["data_dir"] == "shell_data"
    assert is_interactive()
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    assert resolve_wrds_id() == "shell_user"


def test_project_passfile_used_by_driver_and_restored_on_failure(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)
    monkeypatch.setenv("PGPASSFILE", "shell_passfile")
    monkeypatch.delenv("PG_UNRELATED", raising=False)
    (tmp_path / ".env").write_text("PGPASSFILE=project_passfile\nPG_UNRELATED=value\n")
    assert str(resolve_connection_target().passfile) == "project_passfile"
    assert str(resolve_connection_target(passfile="explicit").passfile) == "explicit"

    def connect(uri):
        assert os.environ["PGPASSFILE"] == "project_passfile"
        assert "PG_UNRELATED" not in os.environ
        raise RuntimeError("connection failed")

    monkeypatch.setattr("psycopg.connect", connect)
    with pytest.raises(RuntimeError, match="connection failed"):
        get_pg_conn("postgresql://demo@localhost/test")
    assert os.environ["PGPASSFILE"] == "shell_passfile"


@pytest.mark.parametrize(
    ("engine", "numeric_mode", "expected"),
    [
        ("duckdb", None, None),
        ("adbc", None, "text"),
        ("duckdb", "decimal", "decimal"),
        ("duckdb", "text", "text"),
        ("adbc", "float64", "float64"),
    ],
)
def test_resolve_numeric_mode_defaults_and_overrides(engine, numeric_mode, expected):
    assert _resolve_numeric_mode(engine, numeric_mode) == expected


def test_resolve_numeric_mode_rejects_invalid_value():
    with pytest.raises(ValueError, match="numeric_mode must be one of"):
        _resolve_numeric_mode("duckdb", "bogus")
