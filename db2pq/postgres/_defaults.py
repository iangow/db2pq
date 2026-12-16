from __future__ import annotations

import getpass

from .._settings import settings


def resolve_pg_connection(
    *,
    user: str | None = None,
    host: str | None = None,
    dbname: str | None = None,
    port: int | None = None,
) -> tuple[str, str, str, int]:
    env = settings()
    user = user or env.get("PGUSER") or getpass.getuser()
    host = host or env.get("PGHOST", "localhost")
    dbname = dbname or env.get("PGDATABASE") or user
    port = int(port or env.get("PGPORT") or 5432)
    return user, host, dbname, port

def resolve_uri(
    user: str | None = None,
    host: str | None = None,
    dbname: str | None = None,
    port: int | None = None,
) -> str:
    """
    Stuff
    """
    user, host, dbname, port = resolve_pg_connection(
        user=user, host=host, dbname=dbname, port=port
    )
    uri = f"postgres://{user}@{host}:{port}/{dbname}"
    return uri
