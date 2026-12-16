from __future__ import annotations

import getpass
import json
import os
from pathlib import Path
import subprocess
import sys

import psycopg
import pytest

from db2pq import close_adbc_cached
from db2pq._settings import libpq_environment, settings


_LOCAL_PG_FIXTURES = {
    "pg_test_config",
    "src_pg_conn",
    "dst_pg_conn",
    "require_source_table",
}


def pytest_addoption(parser):
    group = parser.getgroup("db2pq")
    group.addoption(
        "--run-pg", action="store_true", help="Include self-contained PostgreSQL tests"
    )
    group.addoption(
        "--run-pg-data", action="store_true", help="Include tests using preloaded PostgreSQL tables"
    )
    group.addoption("--run-wrds", action="store_true", help="Include read-only live WRDS tests")


def pytest_collection_modifyitems(config, items):
    selected, deselected = [], []
    for item in items:
        if _LOCAL_PG_FIXTURES.intersection(item.fixturenames):
            item.add_marker(pytest.mark.local_pg)
        if "require_source_table" in item.fixturenames:
            item.add_marker(pytest.mark.local_data)

        required = []
        if item.get_closest_marker("wrds"):
            required.append("--run-wrds")
        if item.get_closest_marker("local_data"):
            required.append("--run-pg-data")
        elif item.get_closest_marker("local_pg"):
            required.append("--run-pg")

        if all(config.getoption(flag) for flag in required):
            selected.append(item)
        else:
            deselected.append(item)

    if deselected:
        config.hook.pytest_deselected(items=deselected)
        items[:] = selected


@pytest.fixture(scope="session")
def pg_test_config() -> dict[str, str | int]:
    env = settings()
    default_user = env.get("PGUSER") or getpass.getuser()
    default_host = env.get("PGHOST") or "localhost"
    default_port = env.get("PGPORT") or "5432"
    src_user = env.get("DB2PQ_TEST_SRC_PGUSER", env.get("DB2PQ_TEST_PGUSER", default_user))
    src_host = env.get("DB2PQ_TEST_SRC_PGHOST", env.get("DB2PQ_TEST_PGHOST", default_host))
    src_port = int(env.get("DB2PQ_TEST_SRC_PGPORT", env.get("DB2PQ_TEST_PGPORT", default_port)))
    dst_user = env.get("DB2PQ_TEST_DST_PGUSER", env.get("DB2PQ_TEST_PGUSER", src_user))
    dst_host = env.get("DB2PQ_TEST_DST_PGHOST", env.get("DB2PQ_TEST_PGHOST", src_host))
    dst_port = int(env.get("DB2PQ_TEST_DST_PGPORT", env.get("DB2PQ_TEST_PGPORT", str(src_port))))
    database = env.get("DB2PQ_TEST_DB", "test")
    src_db = env.get("DB2PQ_TEST_SRC_DB", database)
    dst_db = env.get("DB2PQ_TEST_DST_DB", database)
    return {
        "user": src_user,
        "host": src_host,
        "port": src_port,
        "src_user": src_user,
        "src_host": src_host,
        "src_port": src_port,
        "dst_user": dst_user,
        "dst_host": dst_host,
        "dst_port": dst_port,
        "src_db": src_db,
        "dst_db": dst_db,
    }


def _connect_or_skip(uri: str):
    try:
        with libpq_environment():
            return psycopg.connect(uri)
    except Exception as exc:  # pragma: no cover - skip path depends on local env
        pytest.skip(f"PostgreSQL connection unavailable for integration test: {exc}")


@pytest.fixture(scope="session")
def src_pg_conn(pg_test_config):
    uri = (
        f"postgresql://{pg_test_config['src_user']}@{pg_test_config['src_host']}:"
        f"{pg_test_config['src_port']}/{pg_test_config['src_db']}"
    )
    with _connect_or_skip(uri) as conn:
        yield conn


@pytest.fixture(scope="session")
def dst_pg_conn(pg_test_config):
    uri = (
        f"postgresql://{pg_test_config['dst_user']}@{pg_test_config['dst_host']}:"
        f"{pg_test_config['dst_port']}/{pg_test_config['dst_db']}"
    )
    with _connect_or_skip(uri) as conn:
        yield conn


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def run_cli(tmp_path):
    """Run the installed CLI with closed stdin and isolated settings."""
    (tmp_path / ".env").touch()
    cli_env = {
        "HOME": str(tmp_path),
        "PGPASSFILE": str(tmp_path / "pgpass"),
        "DB2PQ_NONINTERACTIVE": "1",
        "PATH": str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", ""),
    }
    if "SYSTEMROOT" in os.environ:
        cli_env["SYSTEMROOT"] = os.environ["SYSTEMROOT"]

    def run(*args, env=None, console=False):
        command = ["db2pq"] if console else [sys.executable, "-m", "db2pq"]
        return subprocess.run(
            [*command, *args], cwd=tmp_path, env={**cli_env, **(env or {})},
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=15,
        )

    return run


@pytest.fixture
def inspect_export(run_cli, data_dir):
    """Cross-check both CLI views of a file produced by a database test."""
    def inspect(schema, table):
        name = f"{schema}.{table}"
        listing = run_cli("inventory", "--schema", schema, "--data-dir", data_dir, "--json")
        check = run_cli("check", name, "--data-dir", data_dir, "--json")
        assert listing.returncode == check.returncode == 0
        result = json.loads(check.stdout)
        assert result["ok"] and result["present"] == [name]
        row, = result["tables"]
        assert row in json.loads(listing.stdout)["tables"]
        assert Path(row["path"]) == data_dir / schema / f"{table}.parquet"
        return row

    return inspect


@pytest.fixture(autouse=True)
def clear_adbc_cache():
    close_adbc_cached()
    yield
    close_adbc_cached()


def _table_exists(conn, schema: str, table: str) -> bool:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name = %s
            LIMIT 1
            """,
            (schema, table),
        )
        return cur.fetchone() is not None


@pytest.fixture
def require_source_table(src_pg_conn):
    def _require(schema: str, table: str) -> None:
        if not _table_exists(src_pg_conn, schema, table):
            pytest.skip(f"Source table {schema}.{table} is not available in the local test DB")

    return _require
