import json
from pathlib import Path
import sys
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from db2pq import pq_archive, pq_check, pq_inventory, pq_last_modified, pq_restore
from db2pq.inventory import data_dir_info


def _write(root, schema, table, n=3, modified=None):
    path = root / schema / f"{table}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    tbl = pa.table({"a": list(range(n)), "b": ["x"] * n})
    if modified:
        tbl = tbl.replace_schema_metadata({"last_modified": modified})
    pq.write_table(tbl, path)
    return path


def test_pq_inventory_reports_rows_columns_and_last_modified(tmp_path):
    _write(tmp_path, "crsp", "dsi", n=5, modified="Last modified: 2026-01-02")
    _write(tmp_path, "comp", "funda", n=2)
    (tmp_path / "crsp" / ".temp_dsf.parquet").write_bytes(b"")

    _write(tmp_path / "crsp", "archive", "dsi_20260101T010101Z")
    rows = pq_inventory(data_dir=tmp_path)
    assert json.loads(json.dumps(rows)) == rows

    assert [(r["schema"], r["table"]) for r in rows] == [("comp", "funda"), ("crsp", "dsi")]
    dsi = rows[1]
    assert (dsi["n_rows"], dsi["n_columns"]) == (5, 2)
    assert dsi["last_modified"] == "Last modified: 2026-01-02"
    assert rows[0]["last_modified"] is None
    assert pq_inventory("crsp", data_dir=tmp_path) == [dsi]


def test_pq_inventory_of_a_missing_directory_is_empty(tmp_path):
    assert pq_inventory(data_dir=tmp_path / "nope") == []


def test_pq_check_lists_missing_tables_and_creates_nothing(tmp_path):
    _write(tmp_path, "crsp", "dsi")

    result = pq_check(["crsp.dsi", ("funda", "comp")], data_dir=tmp_path)

    assert result["ok"] is False
    assert result["present"] == ["crsp.dsi"]
    assert result["missing"] == ["comp.funda"]
    assert not (tmp_path / "comp").exists()


def test_pq_check_flags_an_unreadable_file_as_missing(tmp_path):
    bad = tmp_path / "crsp" / "dsf.parquet"
    bad.parent.mkdir(parents=True)
    bad.write_bytes(b"not parquet")

    result = pq_check(["crsp.dsf"], data_dir=tmp_path)

    assert result["missing"] == ["crsp.dsf"]
    assert result["tables"][0]["error"]


def test_pq_check_rejects_a_name_without_schema(tmp_path):
    with pytest.raises(ValueError, match="schema.table"):
        pq_check(["dsf"], data_dir=tmp_path)


def test_check_single_string_and_json(tmp_path):
    path = _write(tmp_path, "ff", "factors_monthly")
    result = pq_check("ff.factors_monthly", data_dir=tmp_path)

    assert result["ok"] and result["missing"] == []
    assert result["tables"] == pq_inventory(data_dir=tmp_path)
    assert result["tables"][0]["size_bytes"] == path.stat().st_size
    assert json.loads(json.dumps(result)) == result


@pytest.mark.parametrize("spec", ["crsp.", ".dsf", "crsp../dsf", ("x",), ("x", "../other")])
def test_check_rejects_invalid_names(tmp_path, spec):
    with pytest.raises(ValueError, match="schema.table"):
        pq_check([spec], data_dir=tmp_path)


@patch.dict("os.environ")
def test_data_dir_from_calling_project(monkeypatch, tmp_path):
    root = tmp_path / "data"
    _write(root, "ff", "factors_monthly")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DATA_DIR", raising=False)
    (tmp_path / ".env").write_text(f"DATA_DIR={root.as_posix()}\n", encoding="utf-8")

    assert pq_check(["ff.factors_monthly"])["ok"]
    assert pq_inventory() == pq_inventory(data_dir=root)
    assert data_dir_info() == {"source": "DATA_DIR", "data_dir": str(root), "exists": True}
    assert data_dir_info(tmp_path)["source"] == "argument"
    assert pq_inventory(data_dir=tmp_path) == []


def test_nested_columns_are_counted_once(tmp_path):
    path = tmp_path / "public" / "nested.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"a": [{"x": 1, "y": 2}]}), path)
    assert pq_inventory(data_dir=tmp_path)[0]["n_columns"] == 1


def test_last_modified_records_and_archives(tmp_path):
    comment = "Monthly (Updated 2026-01-02)"
    _write(tmp_path, "ff", "monthly", modified=comment)
    _write(tmp_path, "comp", "funda")
    _write(tmp_path / "ff", "archive", "monthly_20260102T070000Z", modified=comment)
    _write(tmp_path / "ff", "archive", "other_unknown_modified")
    assert pq_last_modified("monthly", "ff", data_dir=tmp_path) == comment
    rows = pq_last_modified(data_dir=tmp_path, as_records=True)
    assert [r["schema"] for r in rows] == ["comp", "ff"]
    assert rows[1]["last_mod"].date().isoformat() == "2026-01-02"
    archived = pq_last_modified("monthly", "ff", tmp_path, archive=True, as_records=True)
    assert archived == [dict(rows[1], file_name="monthly_20260102T070000Z")]
    assert pq_last_modified(schema="missing", data_dir=tmp_path, as_records=True) == []
    assert pq_last_modified("missing", "missing", data_dir=tmp_path) == ""
    assert not (tmp_path / "missing").exists()


def test_archives_with_the_same_source_date_can_both_be_restored(tmp_path):
    comment = "Monthly (Updated 2026-01-02)"
    paths = []
    for n in (2, 3):
        active = _write(tmp_path, "ff", "monthly", n=n, modified=comment)
        paths.append(Path(pq_archive(file_name=active)))

    first, second = paths
    assert first.parent == active.parent / "archive"
    assert second.parent.parent == first.parent
    assert first.name == second.name
    for n, path in zip((2, 3), paths):
        folder = path.parent.relative_to(active.parent)
        assert pq_restore(path.name, "ff", tmp_path, archive_dir=folder) == str(active)
        assert pq.read_metadata(active).num_rows == n


def test_summaries_without_pandas(tmp_path, monkeypatch):
    _write(tmp_path, "ff", "monthly")
    monkeypatch.setitem(sys.modules, "pandas", None)
    rows = pq_last_modified(schema="ff", data_dir=tmp_path)
    assert rows == pq_last_modified(schema="ff", data_dir=tmp_path, as_records=True)
    assert pq_last_modified("monthly", "ff", tmp_path, archive=True) == []
    assert pq_check("ff.monthly", data_dir=tmp_path)["ok"]


def test_file_metadata_without_arrow_schema_metadata(tmp_path):
    path = tmp_path / "ff" / "monthly.parquet"
    path.parent.mkdir()
    table = pa.table({"a": [1]})
    comment = "Monthly (Updated 2026-01-02)"
    with pq.ParquetWriter(path, table.schema) as writer:
        writer.add_key_value_metadata({"last_modified": comment})
        writer.write_table(table)

    assert pq_last_modified(file_name=path) == comment
    assert pq_inventory(data_dir=tmp_path)[0]["last_modified"] == comment
    assert pq_check("ff.monthly", data_dir=tmp_path)["tables"][0]["last_modified"] == comment


def test_legacy_pandas_summary_when_installed(tmp_path):
    pd = pytest.importorskip("pandas")
    _write(tmp_path, "ff", "monthly")
    summary = pq_last_modified(schema="ff", data_dir=tmp_path)
    assert isinstance(summary, pd.DataFrame)
    assert summary.to_dict("records") == pq_last_modified(
        schema="ff", data_dir=tmp_path, as_records=True
    )
    empty = pq_last_modified("monthly", "ff", tmp_path, archive=True)
    assert empty.empty and list(empty.columns) == list(summary.columns)
