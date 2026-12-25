"""Manifest-based checks, missing-file downloads and deliberate WRDS updates."""
from __future__ import annotations

import os
from pathlib import Path
import tempfile

from ._manifest import read_groups
from .inventory import data_dir_info, pq_check


def _flag(value, name):
    if not isinstance(value, bool):
        raise ValueError(f"`{name}` must be True or False.")


def _plan(dataset, data_dir, manifest, section):
    groups = read_groups(dataset, manifest=manifest, section=section)
    tables = [table for group in groups for table in group.tables]
    if not tables:
        return groups, None, []
    if data_dir is not None and (not isinstance(data_dir, (str, os.PathLike))
                                  or not str(data_dir).strip()):
        raise ValueError("Set DATA_DIR or supply a nonempty `data_dir` for these WRDS tables.")
    info = data_dir_info(data_dir)
    if info["source"] == "cwd":
        raise ValueError("Set DATA_DIR or supply a nonempty `data_dir` for these WRDS tables.")
    root = Path(info["data_dir"]).absolute()
    if root.exists() and not root.is_dir():
        raise ValueError("The data directory points to a file.")
    return groups, root, _files(tables, root)


def _files(tables, root):
    rows = []
    for file in pq_check(tables, data_dir=root)["tables"]:
        path = Path(file["path"])
        status = "present" if file["exists"] and not file["error"] else "missing"
        if file["error"] or (not file["exists"] and os.path.lexists(path)):
            status = "unreadable"
        rows.append(dict(schema=file["schema"], table=file["table"], status=status, path=str(path)))
    return rows


def check_data(dataset=None, *, data_dir=None, manifest="data_manifest.toml", section="datasets") -> list[dict]:
    """Check a project's selected WRDS files offline.

    Parameters
    ----------
    dataset : str or list[str], optional
        Exact keys from the selection section. Omit to select every key.
        Filenames and suffixes are not transformed. With a minimal manifest
        containing only [[wrds]] groups, omit this argument to select all tables.
    data_dir : str or path-like, optional
        Repository root. Explicit arguments override the nearest .env, then
        shell DATA_DIR. A nonempty root is required for nonempty selections.
    manifest : str or path-like
        TOML file, default data_manifest.toml. Each [[wrds]] group lists tables
        in download order. Optional [datasets] maps keys to schema.table arrays;
        [helpers] adds tables for those same keys. Every referenced table must
        have one download definition. A single-table group may use
        options = ["--col-type", "column=int32"], using db2pq's column types.
        No other options or executable commands are accepted. The whole
        manifest is validated before any transfer.
    section : str
        Selection section, default "datasets". Use "chapters" for book manifests.

    Returns
    -------
    list[dict]
        One record per selected table in manifest download order, with schema,
        table, status and path. Status is present, missing or unreadable. Empty
        selections return [] without requiring a data directory or credentials.
        Nothing is written and no database connection or login is attempted.
        A readable footer does not establish completeness or freshness.
    """
    return _plan(dataset, data_dir, manifest, section)[2]


def _fetch_missing(row, root, col_types, wrds_id):
    """Stage and validate a transfer, then publish without replacing any file."""
    from .core import wrds_pg_to_pq
    import pyarrow.parquet as pq

    destination = Path(row["path"])
    if os.path.lexists(destination):
        return False
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".db2pq-fetch-", dir=destination.parent) as folder:
        stage_root = Path(folder)
        wrds_pg_to_pq(row["table"], row["schema"], data_dir=stage_root,
                      col_types=col_types, wrds_id=wrds_id, archive=False)
        staged = stage_root / row["schema"] / f"{row['table']}.parquet"
        if not staged.is_file():
            return False  # Missing source table or no rows; keep local status missing.
        pq.read_metadata(staged)
        # link() atomically refuses an existing destination, including a symlink.
        # If this filesystem cannot hard-link, fail without publishing partial data.
        os.link(staged, destination)
    return True


def fetch_data(dataset=None, *, dry_run=False, data_dir=None, manifest="data_manifest.toml",
               wrds_id=None, section="datasets") -> list[dict]:
    """Download only missing files selected by a project manifest.

    Parameters
    ----------
    dataset, data_dir, manifest, section : optional
        Selection and manifest format as in check_data().
    dry_run : bool
        Preview missing files as planned, without credentials, connections or
        filesystem writes. Existing and unreadable files remain unchanged.
    wrds_id : str, optional
        WRDS username override. Existing db2pq credential settings apply.

    Returns
    -------
    list[dict]
        Records with schema, table, status and path. A successful new download
        has status downloaded. Missing source tables or empty transfers remain
        missing. Transfers are staged, their footers checked, and published
        without replacing existing destinations. Publication requires hard-link
        support at the destination. On failure the current transfer is discarded;
        completed downloads remain available for the next call.
    """
    _flag(dry_run, "dry_run")
    groups, root, rows = _plan(dataset, data_dir, manifest, section)
    types = {table: group.col_types for group in groups for table in group.tables}
    for row in rows:
        if row["status"] != "missing":
            continue
        if dry_run:
            row["status"] = "planned"
        elif _fetch_missing(row, root, types[f"{row['schema']}.{row['table']}"], wrds_id):
            row["status"] = "downloaded"
        else:
            row.update(_files([f"{row['schema']}.{row['table']}"], root)[0])
    return rows


def update_data(dataset=None, *, archive=False, dry_run=False, data_dir=None,
                manifest="data_manifest.toml", wrds_id=None, section="datasets") -> list[dict]:
    """Deliberately update the selected WRDS tables, leaving unreadable files alone.

    Parameters
    ----------
    dataset, data_dir, manifest, section : optional
        Selection and manifest format as in check_data().
    archive : bool
        Preserve replaced files using wrds_update_pq(). Default False.
    dry_run : bool
        Preview readable and missing files as planned, without connections,
        credentials or filesystem writes. This cannot determine freshness.
    wrds_id : str, optional
        WRDS username override. Existing db2pq credential settings apply.

    Returns
    -------
    list[dict]
        Records with schema, table, local status and path. Completed updates
        recheck local files rather than assuming a download from a returned path.
        An additional update_status key records each attempted update's
        UpdateResult.status, including unknown_source_date or missing_table.
        Unreadable files are never passed to the updater. Empty selections
        return [] without requiring a data directory or credentials.
    """
    _flag(archive, "archive")
    _flag(dry_run, "dry_run")
    groups, root, rows = _plan(dataset, data_dir, manifest, section)
    if dry_run:
        return [{**row, "status": "planned" if row["status"] != "unreadable" else "unreadable"}
                for row in rows]
    from .core import wrds_update_pq

    types = {table: group.col_types for group in groups for table in group.tables}
    outcomes = {}
    for row in rows:
        if row["status"] == "unreadable":
            continue
        name = f"{row['schema']}.{row['table']}"
        result = wrds_update_pq(row["table"], row["schema"], data_dir=root,
                                archive=archive, wrds_id=wrds_id, col_types=types[name])
        outcomes[name] = result.status
    refreshed = _files([f"{row['schema']}.{row['table']}" for row in rows], root) if rows else []
    for row in refreshed:
        outcome = outcomes.get(f"{row['schema']}.{row['table']}")
        if outcome is not None:
            row["update_status"] = outcome
    return refreshed
