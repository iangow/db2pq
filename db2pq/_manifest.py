"""Validate a project manifest before inspecting files or transferring data."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.9 and 3.10
    import tomli as tomllib

from .types import _TYPE_ALIASES

_TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*")
_COLUMN_TYPE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=([A-Za-z][A-Za-z0-9_]*)")


@dataclass(frozen=True)
class DownloadGroup:
    tables: tuple[str, ...]
    col_types: dict[str, str] | None


def _table_list(value, *, empty=True):
    if (not isinstance(value, list) or (not empty and not value)
            or any(not isinstance(name, str) or not _TABLE.fullmatch(name) for name in value)):
        raise ValueError("Use arrays of schema.table names in the WRDS manifest.")
    return value


def _column_types(tables, options):
    if options is None or options == []:
        return None
    if (len(tables) != 1 or not isinstance(options, list) or len(options) % 2
            or any(flag != "--col-type" for flag in options[::2])):
        raise ValueError("Only --col-type column=type pairs on a single table are supported.")
    types = {}
    for pair in options[1::2]:
        match = _COLUMN_TYPE.fullmatch(pair) if isinstance(pair, str) else None
        if match is None:
            raise ValueError("Expected --col-type column=type.")
        column, dtype = match.groups()
        if column in types:
            raise ValueError("Duplicate column type override.")
        if dtype.lower() not in _TYPE_ALIASES:
            raise ValueError(f"Unsupported column type: {dtype!r}.")
        types[column] = dtype
    return types


def read_groups(dataset=None, *, manifest="data_manifest.toml", section="datasets"):
    if (not isinstance(section, str) or not section.strip()
            or section in {"wrds", "helpers"}):
        raise ValueError("Supply a section name other than wrds or helpers.")
    try:
        path = Path(manifest).expanduser()
    except (TypeError, ValueError):
        raise ValueError("Supply the path to data_manifest.toml in `manifest`.") from None
    try:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
    except (OSError, ValueError) as exc:
        raise ValueError(f"Cannot read or parse {path}: {exc}") from exc

    selections = data.get(section)
    helpers = data.get("helpers", {})
    if not isinstance(helpers, dict):
        raise ValueError("Use a [helpers] section mapping dataset keys to tables.")
    if selections is None:
        if dataset is not None or section != "datasets":
            raise ValueError(f"The manifest needs a [{section}] section with named datasets.")
        if helpers:
            raise ValueError(f"Each [helpers] entry must name a dataset in [{section}].")
        if "wrds" not in data:
            raise ValueError("The manifest needs [[wrds]] downloads or a named selection section.")
        wanted = None  # Minimal manifest: select every download group.
    else:
        if not isinstance(selections, dict) or not selections or any(not k for k in selections):
            raise ValueError(f"The manifest needs a [{section}] section with named datasets.")
        if not isinstance(helpers, dict) or not helpers.keys() <= selections.keys():
            raise ValueError(f"Each [helpers] entry must name a dataset in [{section}].")
        for tables in [*selections.values(), *helpers.values()]:
            _table_list(tables)
        if dataset is None:
            selected = list(selections)
        elif isinstance(dataset, str):
            selected = [dataset]
        elif isinstance(dataset, (list, tuple)):
            selected = list(dataset)
        else:
            raise ValueError("Supply one or more dataset names.")
        if not selected or any(not isinstance(k, str) or not k for k in selected):
            raise ValueError("Supply one or more dataset names.")
        unknown = list(dict.fromkeys(k for k in selected if k not in selections))
        if unknown:
            raise ValueError(f"Unknown dataset: {', '.join(unknown)}. Use a key from [{section}].")
        wanted = {table for key in selected for table in selections[key] + helpers.get(key, [])}

    downloads = data.get("wrds", [])
    if not isinstance(downloads, list):
        raise ValueError("Use [[wrds]] download groups, not a [wrds] section.")
    groups, defined = [], set()
    for group in downloads:
        if not isinstance(group, dict) or set(group) - {"tables", "options"}:
            raise ValueError("Use only tables and options in each [[wrds]] group.")
        tables = _table_list(group.get("tables"), empty=False)
        if len(set(tables)) != len(tables) or defined.intersection(tables):
            raise ValueError("Define each WRDS table in only one download group.")
        defined.update(tables)
        types = _column_types(tables, group.get("options"))
        selected_tables = tuple(t for t in tables if wanted is None or t in wanted)
        if selected_tables:
            groups.append(DownloadGroup(selected_tables, types))
    if selections is not None:
        required = {t for tables in [*selections.values(), *helpers.values()] for t in tables}
        missing = sorted(required - defined)
        if missing:
            raise ValueError(f"No [[wrds]] download defined for {', '.join(missing)}.")
    return groups
