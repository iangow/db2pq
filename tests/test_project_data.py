"""Offline contract tests for project manifests and publication safety."""
from pathlib import Path
import inspect
import os
from typing import get_type_hints

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import db2pq
from db2pq import core, project_data
from db2pq.results import UpdateResult


@pytest.fixture(autouse=True)
def offline(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    for key in ("DATA_DIR", "WRDS_ID", "WRDS_USER", "WRDS_PASSWORD", "PGPASSWORD"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("PGPASSFILE", str(tmp_path / "unused-password-file"))
    monkeypatch.setenv("DB2PQ_NONINTERACTIVE", "1")
    def forbidden(*args, **kwargs):
        pytest.fail("Unexpected credentials or database connection")
    monkeypatch.setattr("db2pq.credentials.ensure_wrds_access", forbidden)
    monkeypatch.setattr("psycopg.connect", forbidden)
    monkeypatch.setattr(core, "wrds_pg_to_pq", forbidden)
    monkeypatch.setattr(core, "wrds_update_pq", forbidden)


def manifest(tmp_path, text=None):
    path = tmp_path / "data_manifest.toml"
    path.write_text(text if text is not None else '''
[[wrds]]
tables = ["crsp.link"]
options = ["--col-type", "permno=int32"]
[[wrds]]
tables = ["comp.funda", "crsp.dsi", "comp.company", "comp.unused"]
[datasets]
analysis = ["comp.funda", "crsp.link"]
other = ["comp.company", "comp.funda"]
intro = []
[helpers]
analysis = ["crsp.dsi", "comp.funda"]
''', encoding="utf-8")
    return path


def write(root, name, values=None):
    schema, table = name.split(".")
    path = Path(root) / schema / f"{table}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"id": values or [1]}), path)
    return path


def test_minimal_manifest_selects_all_download_groups(tmp_path):
    path = manifest(tmp_path, '[[wrds]]\ntables = ["crsp.dsi", "comp.funda"]\n')
    root = tmp_path / "data"
    rows = db2pq.fetch_data(manifest=path, data_dir=root, dry_run=True)
    assert [r["table"] for r in rows] == ["dsi", "funda"]
    assert all(r["status"] == "planned" for r in rows)
    assert not root.exists()
    with pytest.raises(ValueError, match="datasets"):
        db2pq.check_data("analysis", manifest=path, data_dir=root)


@pytest.mark.parametrize("function", [db2pq.check_data, db2pq.fetch_data, db2pq.update_data])
def test_empty_selection_needs_no_data_dir_or_credentials(tmp_path, function):
    path = manifest(tmp_path)
    assert function("intro", manifest=path) == []
    assert sorted(p.name for p in tmp_path.iterdir()) == ["data_manifest.toml"]


def test_selection_deduplicates_and_keeps_download_order(tmp_path):
    path = manifest(tmp_path)
    root = tmp_path / "data"
    rows = db2pq.fetch_data(["other", "analysis", "analysis"], manifest=path,
                            data_dir=root, dry_run=True)
    assert [r["table"] for r in rows] == ["link", "funda", "dsi", "company"]
    assert all(r["status"] == "planned" for r in rows)
    assert db2pq.update_data(manifest=path, data_dir=root, dry_run=True) == rows
    for name in ("analysis.qmd", "analysis-pq.qmd"):
        with pytest.raises(ValueError, match="Unknown dataset"):
            db2pq.check_data(name, manifest=path, data_dir=root)
    assert not root.exists()


def test_custom_sections_and_literal_filename_keys(tmp_path):
    path = manifest(tmp_path, '[[wrds]]\ntables=["comp.funda"]\n[tasks]\n'
                    'analysis=["comp.funda"]\n"analysis.qmd"=[]\n')
    assert db2pq.check_data("analysis.qmd", manifest=path, section="tasks") == []
    rows = db2pq.check_data("analysis", manifest=path, section="tasks", data_dir=tmp_path)
    assert rows[0]["table"] == "funda"
    with pytest.raises(ValueError, match="nonexistent"):
        db2pq.check_data(manifest=path, section="nonexistent")


@pytest.mark.parametrize("section", [None, "", "wrds", "helpers", ["datasets"]])
def test_invalid_sections(tmp_path, section):
    with pytest.raises(ValueError, match="section name"):
        db2pq.check_data(manifest=manifest(tmp_path), section=section)


@pytest.mark.parametrize("dataset", [[], [None], [""], 1, {"analysis"}])
def test_invalid_selectors(tmp_path, dataset):
    with pytest.raises(ValueError, match="dataset names"):
        db2pq.check_data(dataset, manifest=manifest(tmp_path))


@pytest.mark.parametrize("text, message", [
    ('[datasets', 'read or parse'),
    ('', 'manifest needs'),
    ('[datasets]\na=["comp.funda"]', 'No .*download defined'),
    ('[datasets]\na=[]\n[helpers]\nb=[]', 'helpers'),
    ('[datasets]\na=["../comp.funda"]', 'schema.table'),
    ('[wrds]\ntables=["comp.funda"]', 'download groups'),
    ('[[wrds]]\ntables=["comp.funda", "comp.funda"]', 'only one'),
    ('[[wrds]]\ntables=["comp.funda"]\n[[wrds]]\ntables=["comp.funda"]', 'only one'),
    ('[[wrds]]\ntables=["comp.funda"]\nforce=true', 'only tables'),
    ('[[wrds]]\ntables=["comp.funda"]\noptions=["--force", "x"]', 'col-type'),
    ('[[wrds]]\ntables=["comp.funda", "crsp.dsi"]\noptions=["--col-type", "x=int32"]', 'single table'),
    ('[[wrds]]\ntables=["comp.funda"]\noptions=["--col-type", "x"]', 'column=type'),
    ('[[wrds]]\ntables=["comp.funda"]\noptions=["--col-type", "x=bogus"]', 'Unsupported column type'),
    ('[[wrds]]\ntables=["comp.funda"]\noptions=["--col-type", "x=int32", "--col-type", "x=int64"]', 'Duplicate column'),
    ('[[wrds]]\ntables=["comp.funda"]\n[datasets]\nok=["comp.funda"]\nbad=["crsp.dsi"]', 'No .*download defined'),
])
def test_invalid_manifests_fail_before_transfer(tmp_path, text, message):
    root = tmp_path / "data"
    with pytest.raises(ValueError, match=message):
        db2pq.fetch_data(manifest=manifest(tmp_path, text), data_dir=root)
    assert not root.exists()


def test_data_dir_validation_and_project_settings(tmp_path, monkeypatch):
    path = manifest(tmp_path)
    with pytest.raises(ValueError, match="Set DATA_DIR"):
        db2pq.check_data("analysis", manifest=path)
    for root in ("", " ", 42):
        with pytest.raises(ValueError, match="nonempty"):
            db2pq.fetch_data("analysis", manifest=path, data_dir=root, dry_run=True)
    with pytest.raises(ValueError, match="points to a file"):
        db2pq.check_data("analysis", manifest=path, data_dir=path)
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED")
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "shell-data"))
    (tmp_path / ".env").write_text("DATA_DIR=./project-data\n")
    rows = db2pq.fetch_data("analysis", manifest=path, dry_run=True)
    assert all("project-data" in r["path"] for r in rows)
    rows = db2pq.fetch_data("analysis", manifest=path, data_dir=tmp_path / "explicit", dry_run=True)
    assert all("explicit" in r["path"] for r in rows)
    assert os.environ["DATA_DIR"] == str(tmp_path / "shell-data")


def test_present_unreadable_directories_and_dangling_links_are_preserved(tmp_path):
    path = manifest(tmp_path)
    root = tmp_path / "data"
    good = write(root, "comp.funda")
    bad = write(root, "crsp.dsi")
    bad.write_bytes(b"bad parquet")
    rows = db2pq.fetch_data("analysis", manifest=path, data_dir=root, dry_run=True)
    assert [r["status"] for r in rows] == ["planned", "present", "unreadable"]
    assert bad.read_bytes() == b"bad parquet"
    assert pq.read_table(good).num_rows == 1
    for name in ("crsp.link", "comp.company"):
        schema, table = name.split(".")
        target = root / schema / f"{table}.parquet"
        target.parent.mkdir(exist_ok=True)
        if name.startswith("crsp"):
            target.mkdir()
        else:
            target.symlink_to(root / "nonexistent")
    rows = db2pq.fetch_data(manifest=path, data_dir=root)
    assert [r["status"] for r in rows] == ["unreadable", "present", "unreadable", "unreadable"]
    assert (root / "comp/company.parquet").is_symlink()


def test_fetch_stages_validates_and_passes_column_types(tmp_path, monkeypatch):
    path = manifest(tmp_path)
    root = tmp_path / "data"
    calls = []
    def transfer(table, schema, **kwargs):
        assert kwargs["data_dir"] != root
        assert kwargs["wrds_id"] == "test-user"
        assert kwargs["archive"] is False
        calls.append((f"{schema}.{table}", kwargs["col_types"]))
        return write(kwargs["data_dir"], f"{schema}.{table}")
    monkeypatch.setattr(core, "wrds_pg_to_pq", transfer)
    rows = db2pq.fetch_data("analysis", manifest=path, data_dir=root, wrds_id="test-user")
    assert calls == [("crsp.link", {"permno": "int32"}), ("comp.funda", None), ("crsp.dsi", None)]
    assert all(r["status"] == "downloaded" for r in rows)
    assert all(pq.read_table(r["path"]).num_rows == 1 for r in rows)
    calls.clear()
    assert all(r["status"] == "present" for r in db2pq.fetch_data("analysis", manifest=path, data_dir=root))
    assert not calls
    assert not list(root.rglob(".db2pq-fetch-*"))


def test_failed_and_racing_fetches_never_replace_a_destination(tmp_path, monkeypatch):
    path = manifest(tmp_path, '[[wrds]]\ntables=["comp.funda"]')
    root = tmp_path / "data"
    def broken(table, schema, **kwargs):
        stage = write(kwargs["data_dir"], f"{schema}.{table}")
        stage.write_bytes(b"truncated")
    monkeypatch.setattr(core, "wrds_pg_to_pq", broken)
    with pytest.raises(pa.ArrowInvalid):
        db2pq.fetch_data(manifest=path, data_dir=root)
    assert not (root / "comp/funda.parquet").exists()
    assert not list(root.rglob(".db2pq-fetch-*"))
    def competing(table, schema, **kwargs):
        write(kwargs["data_dir"], f"{schema}.{table}")
        write(root, f"{schema}.{table}", [9, 10])
    monkeypatch.setattr(core, "wrds_pg_to_pq", competing)
    with pytest.raises(FileExistsError):
        db2pq.fetch_data(manifest=path, data_dir=root)
    assert pq.read_table(root / "comp/funda.parquet")["id"].to_pylist() == [9, 10]


def test_missing_or_empty_source_does_not_claim_download(tmp_path, monkeypatch):
    path = manifest(tmp_path, '[[wrds]]\ntables=["comp.funda"]')
    monkeypatch.setattr(core, "wrds_pg_to_pq", lambda *args, **kwargs: None)
    assert db2pq.fetch_data(manifest=path, data_dir=tmp_path)[0]["status"] == "missing"


def test_updates_forward_options_skip_unreadable_and_recheck(tmp_path, monkeypatch):
    path = manifest(tmp_path)
    root = tmp_path / "data"
    write(root, "crsp.dsi").write_bytes(b"leave unchanged")
    calls = []
    def update(table, schema, **kwargs):
        assert kwargs["archive"] is True
        assert kwargs["wrds_id"] == "test-user"
        calls.append((f"{schema}.{table}", kwargs["col_types"]))
        write(root, f"{schema}.{table}")
        return UpdateResult("written", "ignored-return-path")
    monkeypatch.setattr(core, "wrds_update_pq", update)
    rows = db2pq.update_data("analysis", manifest=path, data_dir=root, archive=True, wrds_id="test-user")
    assert calls == [("crsp.link", {"permno": "int32"}), ("comp.funda", None)]
    assert [r["status"] for r in rows] == ["present", "present", "unreadable"]
    assert [r.get("update_status") for r in rows] == ["written", "written", None]
    assert (root / "crsp/dsi.parquet").read_bytes() == b"leave unchanged"


@pytest.mark.parametrize("outcome", ["up_to_date", "unknown_source_date", "missing_table", "no_rows"])
def test_update_keeps_backend_outcomes_without_claiming_download(tmp_path, monkeypatch, outcome):
    path = manifest(tmp_path, '[[wrds]]\ntables=["comp.funda"]')
    monkeypatch.setattr(core, "wrds_update_pq", lambda *a, **k: UpdateResult(outcome))
    rows = db2pq.update_data(manifest=path, data_dir=tmp_path)
    assert rows[0]["status"] == "missing"
    assert rows[0]["update_status"] == outcome


@pytest.mark.parametrize("name,value", [("dry_run", 1), ("archive", None)])
def test_boolean_options_are_strict(tmp_path, name, value):
    with pytest.raises(ValueError, match=name):
        db2pq.update_data(manifest=manifest(tmp_path), **{name: value})


def test_public_generated_signatures_match_implementations():
    for name in ("check_data", "fetch_data", "update_data"):
        assert name in db2pq.__all__
        exported, implementation = getattr(db2pq, name), getattr(project_data, name)
        assert inspect.signature(exported).parameters == inspect.signature(implementation).parameters
        assert get_type_hints(exported) == get_type_hints(implementation)
