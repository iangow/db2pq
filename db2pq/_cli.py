"""Inspect local Parquet files and update them from WRDS or PostgreSQL."""
from __future__ import annotations

import argparse
import json
import sys

from . import __version__
from ._cli_update import add_update_command, archive_default
from .inventory import data_dir_info, pq_check, pq_inventory


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # Format usage errors and errors from the Python helpers consistently.
        raise ValueError(message)


def _doctor(args):
    from pgtoolkit.errors import ParseError
    from psycopg import ProgrammingError

    from .config import get_default_engine
    from .credentials import get_wrds_conninfo, get_wrds_password, has_pgpass_password, is_interactive
    from .postgres.wrds import resolve_wrds_id

    info = data_dir_info(args.data_dir)
    info["version"] = __version__
    info["engine"] = get_default_engine()
    info["archive"] = archive_default()
    info["prompts_enabled"] = is_interactive()
    try:
        user = resolve_wrds_id()
    except ValueError:
        user = None
    info["wrds_id_set"] = bool(user)
    info["wrds_password_env_set"] = bool(get_wrds_password())
    try:
        info["wrds_pgpass_entry"] = bool(user) and has_pgpass_password(get_wrds_conninfo(user))
    except (OSError, ValueError, ParseError, ProgrammingError):
        # A parser exception can contain an entire line from the password file.
        raise ValueError(
            "Cannot inspect WRDS credentials. Check the password file and its permissions."
        ) from None

    problems = []
    if info["source"] == "cwd":
        problems.append("DATA_DIR is unset. Exports default to the working directory.")
    if not info["exists"]:
        problems.append("The data directory does not exist or is not a directory.")
    if not user:
        problems.append("Set WRDS_ID or WRDS_USER to use WRDS.")
    elif not info["wrds_pgpass_entry"]:
        problems.append("No matching WRDS entry in the PostgreSQL password file.")

    if args.json:
        info["agent_guide"] = args.agent_guide
        print(json.dumps({**info, "problems": problems}, indent=2))
    else:
        for name, value in info.items():
            print(f"{name}: {value}")
        for problem in problems:
            print(f"Warning: {problem}")
    return 0


def _inventory(args):
    info = data_dir_info(args.data_dir)
    rows = pq_inventory(args.schema, data_dir=info["data_dir"])
    if args.json:
        print(json.dumps({**info, "tables": rows}, indent=2))
    elif not rows:
        print(f"No Parquet files found under {info['data_dir']}.")
    else:
        print("Table\tRows\tColumns\tLast modified")
        for row in rows:
            name = f"{row['schema']}.{row['table']}"
            if row["error"]:
                print(f"{name}\tUNREADABLE\t-\t-")
            else:
                print(f"{name}\t{row['n_rows']}\t{row['n_columns']}\t{row['last_modified'] or '-'}")
    return 0


def _check(args):
    result = pq_check(args.tables, data_dir=args.data_dir)
    # The Python helper groups unreadable and absent inputs in "missing".
    result["missing"] = []
    result["unreadable"] = []
    for row in result["tables"]:
        name = f"{row['schema']}.{row['table']}"
        if row["error"]:
            result["unreadable"].append(name)
        elif not row["exists"]:
            result["missing"].append(name)

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        for status in ("present", "missing", "unreadable"):
            for name in result[status]:
                print(f"{status}: {name}")
    return 0 if result["ok"] else 1


def _guide(args):
    from importlib.resources import files

    guide = files("db2pq").joinpath("llms.txt").read_text(encoding="utf-8")
    if args.json:
        print(json.dumps({"guide": guide}))
    else:
        sys.stdout.write(guide)
    return 0


def _parser(prog, as_json):
    common = argparse.ArgumentParser(add_help=False, argument_default=argparse.SUPPRESS)
    common.add_argument("--data-dir", help="Override DATA_DIR for this command.")
    common.add_argument("--json", action="store_true", help="Print JSON.")
    parser = _Parser(
        prog=prog, parents=[common], allow_abbrev=False,
        description="Inspect local Parquet files or update them from WRDS or PostgreSQL.",
    )
    version = json.dumps({"version": __version__}) if as_json else f"db2pq {__version__}"
    parser.add_argument("--version", action="version", version=version)
    commands = parser.add_subparsers(required=True, dest="command")
    options = dict(parents=[common], allow_abbrev=False)
    doctor = commands.add_parser("doctor", help="Show settings and WRDS credential availability.", **options)
    doctor.set_defaults(run=_doctor, agent_guide=f"{prog} guide")
    inventory = commands.add_parser(
        "inventory", aliases=["status"], help="List local Parquet files and metadata.", **options
    )
    inventory.add_argument("--schema", help="Limit the listing to one schema.")
    inventory.set_defaults(run=_inventory)
    check = commands.add_parser(
        "check", help="Exit 1 if any required file is missing or unreadable.", **options
    )
    check.add_argument("tables", metavar="schema.table", nargs="+", help="Required local tables.")
    check.set_defaults(run=_check)
    add_update_command(commands, options)
    guide = commands.add_parser(
        "guide", help="Show the offline agent guide (llms.txt).", allow_abbrev=False
    )
    guide.add_argument("--json", action="store_true", default=argparse.SUPPRESS, help="Print JSON.")
    guide.set_defaults(run=_guide)
    return parser


def main(argv=None, *, prog="db2pq") -> int:
    argv = sys.argv[1:] if argv is None else argv
    as_json = "--json" in argv
    parser = _parser(prog, as_json)
    if not argv:
        parser.print_help(file=sys.stderr)
        return 2
    try:
        args = parser.parse_args(argv, namespace=argparse.Namespace(json=False, data_dir=None))
        return args.run(args)
    except (ValueError, OSError) as exc:
        if as_json:
            print(json.dumps({"error": str(exc)}), file=sys.stderr)
        else:
            print(f"{prog}: {exc}", file=sys.stderr)
        return 2
