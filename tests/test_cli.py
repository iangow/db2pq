"""Exercise both CLI entry points without a database or user credentials."""
import json
import secrets

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from db2pq import __version__


@pytest.mark.parametrize("console", [False, True])
def test_entry_points(run_cli, console):
    version = run_cli("--version", console=console)
    assert version.returncode == 0
    assert version.stdout.strip() == f"db2pq {__version__}"
    assert json.loads(run_cli("--version", "--json", console=console).stdout) == {
        "version": __version__
    }
    help_text = run_cli("--help", console=console)
    assert help_text.returncode == 0
    for name in ("doctor", "inventory", "check", "--json", "--data-dir"):
        assert name in help_text.stdout
    assert "save-wrds-password" not in help_text.stdout


def test_doctor_reports_fallback_without_creating_files(run_cli, tmp_path):
    before = set(tmp_path.iterdir())
    result = run_cli("doctor", "--json")
    assert result.returncode == 0 and not result.stderr
    info = json.loads(result.stdout)
    assert info["version"] == __version__
    assert info["source"] == "cwd"
    assert info["engine"] == "duckdb"
    assert info["prompts_enabled"] is False
    assert not info["wrds_id_set"] and not info["wrds_pgpass_entry"]
    assert any("DATA_DIR" in problem for problem in info["problems"])
    assert set(tmp_path.iterdir()) == before


def test_no_prompts_or_connections_even_when_interactive(monkeypatch, tmp_path, capsys):
    from db2pq._cli import main

    def fail(*args, **kwargs):
        pytest.fail("Unexpected prompt or connection")

    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").touch()
    monkeypatch.setenv("DB2PQ_NONINTERACTIVE", "0")
    monkeypatch.setenv("WRDS_ID", "demo")
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "pgpass"))
    monkeypatch.setattr("builtins.input", fail)
    monkeypatch.setattr("getpass.getpass", fail)
    monkeypatch.setattr("psycopg.connect", fail)
    for args, code in [(["doctor"], 0), (["inventory"], 0), (["check", "ff.test"], 1)]:
        assert main([*args, "--data-dir", "unused", "--json"]) == code
        json.loads(capsys.readouterr().out)
    assert not (tmp_path / "unused").exists()
    assert not (tmp_path / "pgpass").exists()


def test_doctor_reads_project_settings_without_disclosing_credentials(run_cli, tmp_path):
    (tmp_path / ".env").write_text("DATA_DIR=data\nDB2PQ_ENGINE=adbc\nWRDS_USER=demo\n")
    token = secrets.token_hex()
    passfile = tmp_path / "pgpass"
    passfile.write_text(f"*:*:*:demo:{token}\n")
    passfile.chmod(0o600)
    before = passfile.read_bytes()
    env = {
        "WRDS_PASSWORD": token, "WRDS_ID": "shell_user",
        "DATA_DIR": "shell_data", "DB2PQ_ENGINE": "duckdb",
    }
    for flags in ([], ["--json"]):
        result = run_cli("doctor", *flags, env=env)
        assert token not in result.stdout + result.stderr
        assert result.returncode == 0 and not result.stderr
    info = json.loads(result.stdout)
    assert info["engine"] == "adbc"
    assert info["source"] == "DATA_DIR" and info["data_dir"] == "data" and not info["exists"]
    assert info["wrds_id_set"] and info["wrds_password_env_set"] and info["wrds_pgpass_entry"]
    assert passfile.read_bytes() == before
    assert not (tmp_path / "data").exists()


def test_doctor_redacts_password_file_errors(run_cli, tmp_path):
    token = secrets.token_hex()
    passfile = tmp_path / "pgpass"
    passfile.write_text(token + "\n")
    passfile.chmod(0o600)
    result = run_cli("doctor", "--json", env={"WRDS_ID": "demo"})
    assert token not in result.stdout + result.stderr
    assert result.returncode == 2 and not result.stdout
    assert "password file" in json.loads(result.stderr)["error"]


@pytest.fixture
def files(data_dir):
    for schema in ("crsp", "comp"):
        (data_dir / schema).mkdir(parents=True)
    table = pa.table({"x": [1, 2]}).replace_schema_metadata({"last_modified": "2026-01-02"})
    pq.write_table(table, data_dir / "crsp/dsf.parquet")
    pq.write_table(table, data_dir / "comp/funda.parquet")
    (data_dir / "crsp/bad.parquet").write_bytes(b"not parquet")
    return data_dir


def test_inventory_and_status_filter_schema_and_override_data_dir(run_cli, files):
    result = run_cli("--json", "inventory", "--data-dir", files, "--schema", "crsp",
                     env={"DATA_DIR": "unused"})
    alias = run_cli("--data-dir", files, "status", "--schema", "crsp", "--json")
    assert result.returncode == alias.returncode == 0
    assert result.stdout == alias.stdout and not result.stderr
    info = json.loads(result.stdout)
    assert info["source"] == "argument" and info["exists"]
    bad, good = info["tables"]
    assert bad["table"] == "bad" and bad["error"]
    assert good["table"] == "dsf" and good["n_rows"] == 2
    assert good["n_columns"] == 1 and good["last_modified"] == "2026-01-02"
    text = run_cli("inventory", "--data-dir", files)
    assert "crsp.bad\tUNREADABLE" in text.stdout and "comp.funda" in text.stdout


def test_check_distinguishes_unreadable_from_absent(run_cli, files):
    ok = run_cli("check", "crsp.dsf", "comp.funda", "--json", console=True,
                 env={"DATA_DIR": str(files)})
    assert ok.returncode == 0 and not ok.stderr
    assert json.loads(ok.stdout)["ok"]
    args = ["check", "crsp.dsf", "crsp.bad", "ff.missing", "--data-dir", files]
    result = run_cli(*args, "--json")
    assert result.returncode == 1 and not result.stderr
    report = json.loads(result.stdout)
    assert not report["ok"]
    assert report["present"] == ["crsp.dsf"]
    assert report["missing"] == ["ff.missing"]
    assert report["unreadable"] == ["crsp.bad"]
    text = run_cli(*args)
    assert text.returncode == 1
    assert "missing: ff.missing" in text.stdout and "unreadable: crsp.bad" in text.stdout
    assert not (files / "ff").exists()


@pytest.mark.parametrize("args, message", [
    (["check", "dsf"], "schema.table"),
    (["check"], "schema.table"),
    (["inventory", "--schema", "../bad"], "schema"),
    (["doctor"], "engine"),
])
def test_errors_are_concise_and_have_a_distinct_exit_code(run_cli, args, message):
    for flags in ([], ["--json"]):
        result = run_cli(*args, *flags, env={"DB2PQ_ENGINE": "invalid"})
        assert result.returncode == 2 and not result.stdout
        assert "Traceback" not in result.stderr
        error = json.loads(result.stderr)["error"] if flags else result.stderr
        assert message in error
