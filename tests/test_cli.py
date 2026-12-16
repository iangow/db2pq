"""Exercise both CLI entry points without a database or user credentials."""
import json
import secrets
from importlib import resources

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
    for name in ("doctor", "inventory", "check", "update", "guide", "llms.txt",
                 "--json", "--data-dir"):
        assert name in help_text.stdout
    assert "save-wrds-password" not in help_text.stdout


@pytest.mark.parametrize("console, command", [(True, "db2pq"), (False, "python -m db2pq")])
def test_offline_guide_is_discoverable_and_opt_in(run_cli, tmp_path, console, command):
    before = set(tmp_path.iterdir())
    doctor = run_cli("doctor", "--json", console=console)
    assert json.loads(doctor.stdout)["agent_guide"] == f"{command} guide"
    text = run_cli("doctor", console=console)
    assert text.returncode == 0 and not text.stderr
    assert "agent_guide:" not in text.stdout and "llms.txt" not in text.stdout

    guide = resources.files("db2pq").joinpath("llms.txt").read_text(encoding="utf-8")
    assert "db2pq update crsp.msf --dry-run" in guide
    result = run_cli("guide", console=console, env={"DB2PQ_ENGINE": "invalid"})
    assert result.returncode == 0 and not result.stderr
    assert result.stdout == guide
    for args in (["guide", "--json"], ["--json", "guide"]):
        report = run_cli(*args, console=console)
        assert report.returncode == 0 and not report.stderr
        assert json.loads(report.stdout) == {"guide": guide}
    assert set(tmp_path.iterdir()) == before


def test_doctor_reports_fallback_without_creating_files(run_cli, tmp_path):
    before = set(tmp_path.iterdir())
    result = run_cli("doctor", "--json")
    assert result.returncode == 0 and not result.stderr
    info = json.loads(result.stdout)
    assert info["version"] == __version__
    assert info["source"] == "cwd"
    assert info["engine"] == "duckdb"
    assert info["archive"] is False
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


def test_update_preview_prefers_argument_then_project_then_shell(run_cli, tmp_path):
    args = ["update", "crsp.msf", "--dry-run", "--json"]
    env = {"DATA_DIR": "shell_data"}
    (tmp_path / ".env").write_text("DATA_DIR=project_data\n")
    for flags, root in [([], "project_data"), (["--data-dir", "custom"], "custom")]:
        result = run_cli(*args, *flags, env=env)
        assert result.returncode == 0
        assert json.loads(result.stdout)["data_dir"] == root
        assert not (tmp_path / root).exists()
    (tmp_path / ".env").write_text("")
    assert json.loads(run_cli(*args, env=env).stdout)["data_dir"] == "shell_data"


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


@pytest.mark.parametrize("args, message", [
    (["crsp.dsf", "bad"], "schema.table"),
    (["crsp.dsf", "crsp.msf", "--alt-table-name", "sample"], "single table"),
    (["crsp.dsf", "--alt-table-name", "../bad"], "name"),
    (["crsp.dsf", "--alt-table-name", "dsf.sample"], "name"),
    (["crsp.dsf", "--obs", "0"], "positive"),
    (["crsp.dsf", "--obs", "5", "--force"], "subset"),
    (["crsp.dsf", "--keep", "id", "--alt-table-name", "DSF"], "subset"),
    (["crsp.dsf", "--drop", "["], "regex"),
    (["crsp.dsf", "--drop", "^bad"], "--archive"),
    (["crsp.dsf", "--col-type", "id=unknown"], "COLUMN=TYPE"),
    (["crsp.dsf", "--database", "test", "--sas-schema", "crsp"], "WRDS"),
    (["crsp.dsf", "--database", ""], "database name"),
])
def test_update_validates_before_connecting(monkeypatch, tmp_path, capsys, args, message):
    from db2pq._cli import main

    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.delenv("DB2PQ_ARCHIVE", raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setattr("db2pq.wrds_update_pq", lambda *a, **kw: pytest.fail("unexpected export"))
    assert main(["update", *args, "--json"]) == 2
    streams = capsys.readouterr()
    assert not streams.out
    assert message in json.loads(streams.err)["error"]
    assert not list(tmp_path.iterdir())


def test_update_archive_preferences(run_cli, tmp_path):
    args = ["update", "crsp.msf", "--dry-run", "--json"]
    shell = {"DB2PQ_ARCHIVE": "yes"}
    assert json.loads(run_cli(*args).stdout)["archive"] is False
    assert json.loads(run_cli(*args, env=shell).stdout)["archive"] is True

    project = tmp_path / ".env"
    project.write_text("DB2PQ_ARCHIVE=off\n")
    assert json.loads(run_cli(*args, env=shell).stdout)["archive"] is False
    assert json.loads(run_cli(*args, "--archive", env=shell).stdout)["archive"] is True

    project.write_text("DB2PQ_ARCHIVE=1\n")
    shell = {"DB2PQ_ARCHIVE": "0"}
    assert json.loads(run_cli("doctor", "--json", env=shell).stdout)["archive"] is True
    assert json.loads(run_cli(*args, "--no-archive", env=shell).stdout)["archive"] is False
    assert run_cli(*args, "--drop", "^old", env=shell).returncode == 0
    refused = run_cli(*args, "--drop", "^old", "--no-archive", env=shell)
    assert refused.returncode == 2 and "--archive" in refused.stderr
    assert not (tmp_path / "crsp").exists()


def test_invalid_archive_default_fails_before_export(run_cli):
    env = {"DB2PQ_ARCHIVE": "invalid"}
    result = run_cli("update", "crsp.msf", "--json", env=env)
    assert result.returncode == 2 and not result.stdout
    assert "DB2PQ_ARCHIVE" in json.loads(result.stderr)["error"]
    assert run_cli("update", "crsp.msf", "--archive", "--dry-run", env=env).returncode == 0


def test_update_preview_without_credentials(run_cli, files):
    args = ["update", "crsp.msf", "crsp.bad", "crsp.dsf", "--archive", "--force", "--dry-run"]
    result = run_cli("--json", "--data-dir", files, *args, console=True)
    assert result.returncode == 1 and not result.stderr
    report = json.loads(result.stdout)
    assert not report["ok"]
    assert [r["status"] for r in report["tables"]] == ["planned", "unreadable", "planned"]
    assert not (files / "crsp/archive").exists()
    assert not (files / "crsp/msf.parquet").exists()
    subset = run_cli("update", "crsp.msf", "--obs", "5", "--data-dir", "sample", "--dry-run",
                     env={"DATA_DIR": str(files)})
    assert subset.returncode == 0 and "planned" in subset.stdout


def test_update_never_prompts_or_displays_credentials(run_cli, tmp_path):
    token = secrets.token_hex()
    (tmp_path / ".env").write_text("DB2PQ_NONINTERACTIVE=0\n")
    settings = {"WRDS_PASSWORD": token}
    for expected in ("WRDS_ID", "No WRDS password", "password file"):
        result = run_cli("update", "crsp.dsf", "--json", env=settings)
        assert result.returncode == 2 and not result.stdout
        assert expected in json.loads(result.stderr)["error"]
        assert token not in result.stderr
        assert not (tmp_path / "crsp").exists()
        settings["WRDS_ID"] = "test"
        if expected == "No WRDS password":
            password_file = tmp_path / "pgpass"
            assert not password_file.exists()
            password_file.write_text(token + "\n")
            password_file.chmod(0o600)


def test_update_batch_outcomes(monkeypatch, capsys, data_dir):
    from db2pq import UpdateResult
    from db2pq._cli import main

    statuses = ["written", "up_to_date", "missing_table", "unknown_source_date", "no_rows"]
    tables = ["crsp.msf", "crsp.msi", "comp.abc", "comp.def", "comp.ghi"]
    calls = []

    def export(table, schema, **options):
        print("progress")
        calls.append((f"{schema}.{table}", options))
        return UpdateResult(statuses[len(calls) - 1], "example.parquet" if len(calls) == 1 else None)

    monkeypatch.setattr("db2pq.wrds_update_pq", export)
    monkeypatch.setenv("DB2PQ_NONINTERACTIVE", "0")
    args = ["--data-dir", str(data_dir), "update"]
    assert main([*args, *tables, "--archive", "--force", "--json"]) == 1
    streams = capsys.readouterr()
    report = json.loads(streams.out)
    assert not report["ok"] and not streams.err
    assert [row["status"] for row in report["tables"]] == statuses
    assert report["tables"][0]["path"] == "example.parquet"
    assert [name for name, _ in calls] == tables
    assert all(kw["archive"] and kw["force"] for _, kw in calls)
    calls.clear()
    assert main([*args, *tables[:2]]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "crsp.msf: written example.parquet", "crsp.msi: up_to_date",
    ]


def test_update_single_table_options(monkeypatch, capsys, files):
    from db2pq import UpdateResult
    from db2pq._cli import main

    def export(table, schema, **kwargs):
        assert (schema, table) == ("crsp", "msf")
        assert kwargs["keep"] == ["^perm", "^date$"] and kwargs["drop"] == ["^old"]
        assert kwargs["obs"] == 25 and kwargs["alt_table_name"] == "sample"
        assert kwargs["col_types"] == {"permco": "int32", "permno": "int32"}
        assert kwargs["use_sas"] and kwargs["sas_schema"] == "crsp"
        assert not kwargs["batched"]
        return UpdateResult("up_to_date")

    monkeypatch.setattr("db2pq.wrds_update_pq", export)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("DATA_DIR", str(files))
    assert main(["update", "crsp.msf", "--keep", "^perm", "--keep", "^date$", "--drop", "^old",
                 "--obs", "25", "--alt-table-name", "sample", "--col-type", "permco=int32",
                 "--col-type", "permno=int32", "--sas-schema", "crsp", "--no-batching"]) == 0
    assert "up_to_date" in capsys.readouterr().out


def test_update_stops_on_database_error(monkeypatch, capsys, data_dir):
    import os
    import psycopg
    from db2pq.credentials import is_interactive
    from db2pq import UpdateResult
    from db2pq._cli import main

    calls = []
    token = secrets.token_hex()

    def export(table, schema, **options):
        calls.append(table)
        assert not is_interactive()
        assert os.environ["DB2PQ_NONINTERACTIVE"] == "0"
        if len(calls) == 2:
            raise psycopg.OperationalError(token)
        return UpdateResult("up_to_date")

    monkeypatch.chdir(data_dir.parent)
    (data_dir.parent / ".env").write_text("DB2PQ_NONINTERACTIVE=0\n")
    monkeypatch.setenv("DB2PQ_NONINTERACTIVE", "0")
    monkeypatch.setattr("db2pq.wrds_update_pq", export)
    assert main(["update", "crsp.msi", "crsp.msf", "crsp.dsf", "--data-dir", str(data_dir),
                 "--json"]) == 2
    assert os.environ["DB2PQ_NONINTERACTIVE"] == "0"
    assert is_interactive()
    assert calls == ["msi", "msf"]
    streams = capsys.readouterr()
    assert not streams.out and token not in streams.err
    error = json.loads(streams.err)
    assert error["tables"][0]["status"] == "up_to_date"
    assert "crsp.msf" in error["error"]
