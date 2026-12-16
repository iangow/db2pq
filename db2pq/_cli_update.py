"""The update command uses the same date checks and Parquet writers as Python."""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import re
import sys

from ._settings import noninteractive_mode, settings
from .inventory import _split_table, data_dir_info, pq_check
from .results import UpdateResult
from .types import _TYPE_ALIASES


def archive_default() -> bool:
    """Resolve the archive default for the update command."""
    value = settings().get("DB2PQ_ARCHIVE", "0").strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError("Set DB2PQ_ARCHIVE to 1 or 0 (true/false, yes/no or on/off).")


def add_update_command(commands, options):
    parser = commands.add_parser(
        "update", help="Update local Parquet files from WRDS or PostgreSQL.",
        description="Update one or more tables from WRDS, or specify a PostgreSQL database.",
        **options,
    )
    parser.add_argument("tables", nargs="+", metavar="schema.table")
    parser.add_argument("-d", "--database", metavar="NAME",
                        help="Use PostgreSQL with PGHOST, PGPORT and PGUSER instead of WRDS.")
    parser.add_argument("--archive", action=argparse.BooleanOptionalAction, default=None,
                        help="Archive each file before replacing it. Defaults to DB2PQ_ARCHIVE (off).")
    parser.add_argument("--force", action="store_true", help="Skip the source date comparison.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Check local destinations without connecting or writing files.")
    parser.add_argument("--sas-schema", metavar="NAME",
                        help="Read source dates from this WRDS SAS library over SSH.")
    parser.add_argument("--no-batching", dest="batched", action="store_false",
                        help="Read the whole DuckDB result into memory.")
    single = parser.add_argument_group(
        "single-table options",
        "For --keep or --obs, use a different --alt-table-name or a separate --data-dir.",
    )
    single.add_argument("--alt-table-name", metavar="NAME", help="Output name without .parquet.")
    single.add_argument("--obs", type=int, metavar="N", help="Limit the number of rows.")
    single.add_argument("--keep", metavar="REGEX", action="append",
                        help="Keep matching columns. Repeat to match any pattern.")
    single.add_argument("--drop", metavar="REGEX", action="append",
                        help="Exclude matching columns before --keep. Use --archive in place.")
    single.add_argument("--col-type", metavar="COLUMN=TYPE", action="append",
                        help="Override a column type, e.g. permno=int32. Repeat as needed.")
    parser.set_defaults(run=_update)


def _options(args, tables):
    # Validate the entire request before the first connection or file change.
    if args.database is not None and not re.fullmatch(r"[\w.-]+", args.database):
        raise ValueError("--database expects a database name, not a connection string.")
    if args.sas_schema is not None:
        if args.database is not None:
            raise ValueError("--sas-schema is only available for WRDS.")
        if not re.fullmatch(r"[A-Za-z_]\w*", args.sas_schema):
            raise ValueError("--sas-schema expects a SAS library name.")
    if any(not re.fullmatch(r"[\w$]+", part) for pair in tables for part in pair):
        raise ValueError("Expected simple schema.table names, e.g. crsp.msf.")
    if len(set(tables)) != len(tables):
        raise ValueError("Specify each table only once.")
    subset = args.keep or args.obs is not None
    alt = args.alt_table_name
    if len(tables) > 1 and (subset or args.drop or alt is not None or args.col_type):
        raise ValueError("Column, row and output name options require a single table.")
    if alt is not None and not re.fullmatch(r"[\w-]+", alt):
        raise ValueError("--alt-table-name expects a name without a path or extension.")
    if args.obs is not None and args.obs <= 0:
        raise ValueError("--obs must be positive.")
    for pattern in (args.keep or []) + (args.drop or []):
        try:
            re.compile(pattern)
        except re.error:
            raise ValueError(f"Invalid column regex: {pattern!r}") from None

    types = {}
    for item in args.col_type or []:
        name, _, dtype = item.partition("=")
        if not name or dtype.lower() not in _TYPE_ALIASES or name in types:
            raise ValueError("Use --col-type COLUMN=TYPE once per column, e.g. permno=int32.")
        types[name] = dtype.lower()

    archive = archive_default() if args.archive is None else args.archive
    root = data_dir_info(args.data_dir)["data_dir"]
    if (subset or args.drop) and (alt is None or alt.casefold() == tables[0][1].casefold()):
        if Path(root).resolve() == Path(data_dir_info()["data_dir"]).resolve():
            if subset:
                raise ValueError("Use a different --alt-table-name or a separate --data-dir for a subset.")
            if not archive:
                raise ValueError("Use --archive with --drop when updating the default destination.")
    return dict(data_dir=root, archive=archive, force=args.force, alt_table_name=alt,
                batched=args.batched,
                keep=args.keep, drop=args.drop, obs=args.obs, col_types=types or None)


def _postgres_update(table, schema, database, **options):
    # pg_update_pq returns only the path. Use the same update implementation
    # so the CLI can distinguish all five outcomes without parsing messages.
    from .core import _update_pq
    from .postgres._defaults import resolve_uri
    from .postgres.comments import get_pg_comment_conn, get_pg_conn
    from .postgres.introspect import table_exists

    with get_pg_conn(resolve_uri(dbname=database)) as conn:
        if not table_exists(conn, schema, table):
            return UpdateResult("missing_table")
        comment = get_pg_comment_conn(conn, schema=schema, table_name=table)
    return _update_pq(table_name=table, schema=schema, source_kind="pg", source_comment=comment,
                      database=database, threads=3, **options)


def _error_message(exc):
    from pgtoolkit.errors import ParseError
    import psycopg

    # Password file parse errors and database errors may include credentials.
    if isinstance(exc, (ParseError, PermissionError, UnicodeError)):
        return "Check the password file and file permissions."
    if isinstance(exc, psycopg.OperationalError):
        return "Could not connect. Check the database settings and credentials."
    if isinstance(exc, psycopg.errors.InsufficientPrivilege):
        return "The database user lacks permission to read this table."
    if isinstance(exc, ImportError) and "Paramiko" in str(exc):
        return "SAS metadata requires the db2pq[sas] extra."
    if isinstance(exc, ValueError) and str(exc).startswith((
        "WRDS username missing", "No WRDS password found", "PostgreSQL authentication failed",
        "No columns selected", "col_types keys must refer",
    )):
        return str(exc)
    return f"Update failed ({type(exc).__name__}). Check the source, export options and destination."


def _update(args):
    from . import wrds_update_pq
    from .config import get_default_engine

    tables = [_split_table(spec) for spec in args.tables]
    options = _options(args, tables)
    options["engine"] = get_default_engine()
    update = wrds_update_pq
    if args.database is not None:
        update = _postgres_update
        options["database"] = args.database
    elif args.sas_schema:
        options.update(use_sas=True, sas_schema=args.sas_schema)

    rows = []
    report = {"ok": True, "data_dir": options["data_dir"], "archive": options["archive"],
              "tables": rows}
    with noninteractive_mode():
        for schema, table in tables:
            output = args.alt_table_name or table
            local, = pq_check([(output, schema)], data_dir=options["data_dir"])["tables"]
            if local["error"]:
                # In particular, never replace an online-only placeholder.
                status, path = "unreadable", None
            elif args.dry_run:
                status, path = "planned", local["path"]
            else:
                try:
                    # Python helpers print progress. Keep stdout machine-readable.
                    progress = sys.stderr if not args.json and sys.stderr.isatty() else io.StringIO()
                    with redirect_stdout(progress):
                        result = update(table, schema, **options)
                except Exception as exc:
                    message = f"{schema}.{table}: {_error_message(exc)}"
                    if args.json:
                        print(json.dumps({**report, "ok": False, "error": message}), file=sys.stderr)
                        return 2
                    raise ValueError(message) from None
                status, path = result.status, result.path
            rows.append(dict(schema=schema, table=table, status=status, path=path))
            if status not in {"written", "up_to_date", "planned"}:
                report["ok"] = False
            if not args.json:
                print(f"{schema}.{table}: {status}" + (f" {path}" if path else ""), flush=True)
    if args.json:
        print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1
