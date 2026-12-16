"""Resolve db2pq settings against the calling project's nearest .env."""
from __future__ import annotations

import os
from collections import ChainMap
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from threading import RLock

from dotenv import dotenv_values, find_dotenv


# CLI downloads disable prompts even in projects that allow interactive Python.
noninteractive = ContextVar("db2pq_noninteractive", default=False)
_driver_lock = RLock()


@contextmanager
def noninteractive_mode():
    """Disable credential prompts for this operation, including nested exports."""
    token = noninteractive.set(True)
    try:
        yield
    finally:
        noninteractive.reset(token)


def project_values() -> dict[str, str]:
    disabled = os.getenv("PYTHON_DOTENV_DISABLED", "").strip().lower()
    if disabled in {"1", "true", "yes", "on", "t", "y"}:
        return {}
    path = find_dotenv(usecwd=True)
    if not path:
        return {}
    return {k: v for k, v in dotenv_values(path).items() if v is not None}


def settings() -> ChainMap[str, str]:
    # Do not write project defaults into os.environ. A notebook can switch
    # projects or edit .env between calls.
    local = project_values()
    if local.get("WRDS_USER") and not local.get("WRDS_ID"):
        local["WRDS_ID"] = local["WRDS_USER"]
    return ChainMap(local, os.environ)


@lru_cache(maxsize=1)
def _driver_keys() -> set[str]:
    from psycopg.pq import Conninfo

    keys = {opt.envvar.decode() for opt in Conninfo.get_defaults() if opt.envvar}
    # These four are already explicit in db2pq's connection URIs.
    return keys - {"PGUSER", "PGHOST", "PGPORT", "PGDATABASE"}


@contextmanager
def libpq_environment():
    """Let native drivers read settings such as PGPASSFILE without adding secrets to URIs."""
    local = project_values()
    overrides = {k: local[k] for k in _driver_keys().intersection(local)}
    if not overrides:
        yield
        return
    if overrides.get("PGPASSFILE"):
        overrides["PGPASSFILE"] = os.path.expanduser(overrides["PGPASSFILE"])
    with _driver_lock:
        previous = {k: os.getenv(k) for k in overrides}
        try:
            os.environ.update(overrides)
            yield
        finally:
            for key, value in previous.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
