"""Inspect local Parquet metadata without connecting to a database."""
from __future__ import annotations

from pathlib import Path

from ._settings import settings
from .files.parquet import _last_modified_from_footer
from .files.paths import resolve_data_dir


def _valid_name(name) -> bool:
    return (
        isinstance(name, str) and bool(name.strip()) and not name.startswith(".")
        and "/" not in name and "\\" not in name
    )


def _split_table(spec) -> tuple[str, str]:
    """Accept ``"crsp.dsf"`` or ``("dsf", "crsp")`` and return (schema, table)."""
    if isinstance(spec, str):
        schema, _, table = spec.partition(".")
    elif isinstance(spec, (tuple, list)) and len(spec) == 2:
        table, schema = spec
    else:
        raise ValueError("Use a 'schema.table' string or a (table, schema) pair.")
    if not _valid_name(schema) or not _valid_name(table):
        raise ValueError(f"Invalid table {spec!r}. Expected 'schema.table', e.g. 'crsp.dsf'.")
    return schema, table


def _describe(path: Path, schema: str, table: str) -> dict:
    import pyarrow.parquet as pq

    row = {
        "schema": schema,
        "table": table,
        "path": str(path),
        "exists": False,
        "size_bytes": None,
        "n_rows": None,
        "n_columns": None,
        "last_modified": None,
        "error": None,
    }
    try:
        if not path.is_file():
            return row
        row["exists"] = True
        row["size_bytes"] = path.stat().st_size
        footer = pq.read_metadata(path)
        row["n_rows"] = footer.num_rows
        row["n_columns"] = len(footer.schema.to_arrow_schema())
        row["last_modified"] = _last_modified_from_footer(footer) or None
    except (OSError, ValueError, NotImplementedError) as exc:
        row["error"] = f"{type(exc).__name__}: {exc}"
    return row


def data_dir_info(data_dir=None) -> dict:
    """Report which data directory db2pq will use and why.

    Returns a dictionary with ``data_dir`` (resolved path), ``source``
    (``"argument"``, ``"DATA_DIR"`` or ``"cwd"``) and ``exists``. A source of
    ``"cwd"`` means ``DATA_DIR`` is not set and Parquet files would be written
    under the current working directory.
    """
    source = "argument"
    if data_dir is None:
        data_dir = settings().get("DATA_DIR")
        source = "DATA_DIR" if data_dir else "cwd"
        data_dir = data_dir or Path.cwd()
    resolved = resolve_data_dir(data_dir)
    return {"data_dir": str(resolved), "source": source, "exists": resolved.is_dir()}


def pq_inventory(schema=None, *, data_dir=None) -> list[dict]:
    """List the Parquet files in a data directory with their metadata.

    Parameters
    ----------
    schema : str, optional
        Restrict the listing to one schema directory.
    data_dir : str, optional
        Root directory of the Parquet data repository. If omitted, use
        ``DATA_DIR`` or the current working directory.

    Returns
    -------
    list[dict]
        One dictionary per file with keys ``schema``, ``table``, ``path``,
        ``exists``, ``size_bytes``, ``n_rows``, ``n_columns``,
        ``last_modified`` (the string embedded by db2pq, or ``None``) and
        ``error`` (set when the file could not be read). Sorted by schema and
        table. Archive directories are not included.

    Examples
    --------
    >>> from db2pq import pq_inventory
    >>> rows = pq_inventory("crsp")
    >>> import polars as pl  # optional
    >>> inventory = pl.DataFrame(rows, infer_schema_length=None)
    """
    if schema is not None and not _valid_name(schema):
        raise ValueError("Expected a schema name.")
    root = resolve_data_dir(data_dir)
    if not root.is_dir():
        return []
    schema_dirs = [root / schema] if schema else sorted(
        p for p in root.iterdir() if p.is_dir() and not p.name.startswith(".")
    )
    rows = []
    for schema_dir in schema_dirs:
        for path in sorted(schema_dir.glob("*.parquet")):
            if path.name.startswith(".") or path.is_dir():
                continue
            rows.append(_describe(path, schema_dir.name, path.stem))
    return rows


def pq_check(tables, *, data_dir=None) -> dict:
    """Check that the required local files have readable Parquet metadata.

    This checks the footer of each file. It does not check the data pages,
    compare vintages with WRDS or verify that all expected rows are present.

    Parameters
    ----------
    tables : str or iterable
        Table names written as ``"schema.table"`` (``"crsp.dsf"``) or as
        ``(table, schema)`` pairs, the argument order of ``wrds_update_pq``.
        A single string is also accepted.
    data_dir : str, optional
        Root directory of the Parquet data repository.

    Returns
    -------
    dict
        ``data_dir``, ``ok`` (``True`` when nothing is missing or unreadable),
        ``present`` and ``missing`` (lists of ``"schema.table"``), and
        ``tables`` (the per-table dictionaries of ``pq_inventory``). Nothing
        is created on disk.

    Examples
    --------
    >>> from db2pq import pq_check
    >>> pq_check(["crsp.dsf", "comp.funda"])["missing"]
    """
    root = resolve_data_dir(data_dir)
    if isinstance(tables, str):
        tables = [tables]
    rows = []
    present = []
    missing = []
    for spec in tables:
        schema, table = _split_table(spec)
        row = _describe(root / schema / f"{table}.parquet", schema, table)
        rows.append(row)
        names = present if row["exists"] and not row["error"] else missing
        names.append(f"{schema}.{table}")
    return {
        "data_dir": str(root),
        "ok": not missing,
        "present": present,
        "missing": missing,
        "tables": rows,
    }


__all__ = ["data_dir_info", "pq_check", "pq_inventory"]
