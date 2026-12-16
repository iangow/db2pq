from __future__ import annotations

from .._settings import libpq_environment
from ._defaults import resolve_uri
from .wrds import resolve_wrds_id, get_wrds_uri

def get_pg_comment_conn(conn, *, schema: str, table_name: str) -> str | None:
    sql = """
    SELECT obj_description(
             to_regclass(%s),
             'pg_class'
           ) AS comment
    """
    fqname = f"{schema}.{table_name}"

    with conn.cursor() as cur:
        cur.execute(sql, (fqname,))
        row = cur.fetchone()

    return row[0] if row else None

def get_table_comment(conn, *,  schema: str, table_name: str) -> str:
    """Return the table comment from pg_class, or '' if none exists."""

    sql = text(
        """
        SELECT obj_description(
            to_regclass(quote_ident(:schema) || '.' || quote_ident(:table)),
            'pg_class'
        )
        """
    )

    return conn.execute(sql, {"schema": schema, "table": table_name}).scalar() or ""

def set_table_comment(
    conn=None,
    *,
    schema: str,
    table_name: str,
    comment: str | None,
    user: str | None = None,
    host: str | None = None,
    dbname: str | None = None,
    port: int | None = None,
) -> None:
    """
    Set (or clear) a PostgreSQL table comment using psycopg.

    Parameters
    ----------
    conn : psycopg connection, optional
        Open PostgreSQL connection to use. If omitted, create a connection
        using ``user`` / ``host`` / ``dbname`` / ``port``.

    schema : str
        Name of the PostgreSQL schema containing the table.

    table_name : str
        Name of the PostgreSQL table whose comment should be updated.

    comment : str or None
        Comment text to store. Use ``None`` to clear the comment.

    user, host, dbname, port : optional
        PostgreSQL connection settings used only when ``conn`` is omitted.

    Returns
    -------
    None
        This function updates the table comment in place.

    Examples
    ----------
    >>> set_table_comment(schema="crsp", table_name="dsi", comment="Updated 2025-01-31")
    >>> set_table_comment(schema="crsp", table_name="dsi", comment=None)
    """
    from psycopg import sql as psql

    stmt = psql.SQL("COMMENT ON TABLE {}.{} IS {}").format(
        psql.Identifier(schema),
        psql.Identifier(table_name),
        psql.Literal(comment),
    )

    if conn is None:
        uri = resolve_uri(user=user, host=host, dbname=dbname, port=port)
        with get_pg_conn(uri) as managed_conn, managed_conn.cursor() as cur:
            cur.execute(stmt)
            managed_conn.commit()
        return

    with conn.cursor() as cur:
        cur.execute(stmt)

def get_pg_comment(
    table_name: str,
    schema: str,
    *,
    user: str | None = None,
    host: str | None = None,
    dbname: str | None = None,
    port: int | None = None,
) -> str | None:
    from ._defaults import resolve_pg_connection

    user, host, dbname, port = resolve_pg_connection(
        user=user, host=host, dbname=dbname, port=port
    )

    conninfo = f"postgresql://{user}@{host}:{port}/{dbname}"
    with get_pg_conn(conninfo) as conn:
        return get_pg_comment_conn(conn, schema=schema, table_name=table_name)

def get_pg_conn(uri):
    import psycopg

    with libpq_environment():
        return psycopg.connect(uri)

def get_wrds_conn(wrds_id: str | None = None):
    wrds_id = resolve_wrds_id(wrds_id)
    return get_pg_conn(get_wrds_uri(wrds_id))

def get_wrds_comment(
    table_name: str,
    schema: str,
    *,
    wrds_id: str | None = None,
    use_sas: bool = False,
    sas_schema: str | None = None,
    encoding: str = "utf-8",
) -> str | None:
    if use_sas:
        # Lazy import so SAS/paramiko dependency is only needed for SAS lookups.
        from ..sas.stream import get_modified_str

        comment = get_modified_str(
            table_name=table_name,
            sas_schema=sas_schema or schema,
            wrds_id=wrds_id,
            encoding=encoding,
        )
        if not comment:
            print(f"No comment found for {sas_schema or schema}.{table_name}.")
        return comment

    with get_wrds_conn(wrds_id) as conn:
        comment = get_pg_comment_conn(
            conn,
            schema=schema,
            table_name=table_name,
        )
    if not comment:
        print(f"No comment found for {schema}.{table_name}.")
    return comment
