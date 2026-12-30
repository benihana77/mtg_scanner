"""Development database: a full copy of the live database for scanning-station work.

`refresh` copies the live database (`station.mode.LIVE_DB_NAME`) into the development copy
(default `mtg_inventory_dev`) with pg_dump | pg_restore inside the Postgres container, so
boxes, next section numbers and the Scryfall mirror behave exactly like the store's. The live
database is only read. An existing copy is replaced only with `--replace`. Run it on the
computer that hosts the container. `status` shows both databases.

A checkout works on the copy with DB_NAME=mtg_inventory_dev and MTG_MODE=dev in its `.env`;
dev mode never opens the live database and never writes to ManaPool (station/mode.py).

The scanning station's Pi has its own login (`PI_ROLE`, M3a) that can open only the copy, so even
a misconfigured Pi cannot reach live inventory. `pi-login` creates it (or gives it a new password)
and writes the Pi's `.env`; `refresh` grants it again on the new copy, because a fresh copy is a
new database. The role is not a superuser, and CONNECT on every other database is revoked from
PUBLIC (the owner `mtg_admin` is a superuser, so the TUI, cron jobs and this tool are unaffected).

Usage:
    python -m tools.dev_db status
    python -m tools.dev_db refresh [--replace] [--target mtg_inventory_dev]
    python -m tools.dev_db pi-login --db-host 192.168.0.159 --write-env dev/pi.env
"""

import argparse
import os
import secrets
import subprocess
import sys
from typing import Any, Dict, List, Optional

import psycopg2
from psycopg2 import sql

from station import db, mode

CONTAINER = os.getenv("PG_CONTAINER", "mtg_postgres")
PI_ROLE = "mtg_station"   # The Pi's login: the development copy only


def _connect(dbname: str) -> psycopg2.extensions.connection:
    """Opens `dbname` directly: creating and copying databases is maintenance outside the mode guard."""
    return psycopg2.connect(host=db.DB_HOST, port=db.DB_PORT, dbname=dbname, user=db.DB_USER, password=db.DB_PASS)


def database_exists(name: str) -> bool:
    """Returns True if a database called `name` exists on the server."""
    conn = _connect("postgres")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s;", (name,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def describe(name: str) -> Optional[Dict[str, Any]]:
    """Size and contents of a database (inventory rows and copies, mirror cards), or None if it does not exist."""
    if not database_exists(name):
        return None
    conn = _connect(name)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_size_pretty(pg_database_size(current_database()));")
            info: Dict[str, Any] = {"size": cur.fetchone()[0]}
            try:
                cur.execute("SELECT count(*), coalesce(sum(quantity), 0) FROM inventory;")
                info["rows"], info["copies"] = cur.fetchone()
                cur.execute("SELECT count(*) FROM scryfall_cards;")
                info["mirror_cards"] = cur.fetchone()[0]
            except psycopg2.Error as e:
                info["error"] = str(e).strip()
    finally:
        conn.close()
    return info


def refresh(target: str = mode.DEV_DB_NAME, replace: bool = False) -> Dict[str, Any]:
    """Replaces `target` with a fresh copy of the live database.

    Args:
        target (str): Development database to (re)create; never the live database.
        replace (bool): Allow dropping an existing `target`.

    Returns:
        Dict[str, Any]: `describe(target)` after the copy.

    Raises:
        ValueError: If `target` is the live database, or exists and `replace` is False.
        RuntimeError: If pg_dump or pg_restore fails (the copy is then incomplete; refresh again).
    """
    if target == mode.LIVE_DB_NAME:
        raise ValueError(f"The target cannot be the live database '{mode.LIVE_DB_NAME}'.")
    if database_exists(target) and not replace:
        raise ValueError(f"'{target}' already exists; re-run with --replace to overwrite it with a fresh copy.")

    admin = _connect("postgres")
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE);").format(sql.Identifier(target)))
            cur.execute(sql.SQL("CREATE DATABASE {};").format(sql.Identifier(target)))
    finally:
        admin.close()

    dump = subprocess.Popen(["docker", "exec", CONTAINER, "pg_dump", "-U", db.DB_USER, "-Fc", mode.LIVE_DB_NAME],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    restore = subprocess.run(["docker", "exec", "-i", CONTAINER, "pg_restore", "-U", db.DB_USER, "-d", target,
                              "--no-owner"], stdin=dump.stdout, capture_output=True, text=True)
    dump.stdout.close()
    dump_err = dump.stderr.read().decode(errors="replace")
    dump.wait()
    if dump.returncode != 0 or restore.returncode != 0:
        raise RuntimeError(f"Copy failed (pg_dump exit {dump.returncode}, pg_restore exit {restore.returncode}): "
                           f"{(dump_err + restore.stderr).strip()[-1000:]}")
    if role_exists(PI_ROLE):
        grant_pi(target)
    return describe(target) or {}


# ---------------------------------------------------------------------- the Pi's login

def role_exists(role: str) -> bool:
    """Returns True if a login role called `role` exists."""
    conn = _connect("postgres")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s;", (role,))
            return cur.fetchone() is not None
    finally:
        conn.close()


def lockdown_statements(databases: List[str], target: str, role: str = PI_ROLE) -> List[sql.Composed]:
    """Server-wide statements that keep `role` out of every database but `target`.

    New databases give CONNECT to PUBLIC, so it is revoked from PUBLIC on every other database
    (the live one included) and granted to `role` on `target` alone.

    Args:
        databases (List[str]): Every database that accepts connections.
        target (str): The development copy, the one database `role` may open.
        role (str): The Pi's login.

    Raises:
        ValueError: If `target` is the live database.
    """
    if target == mode.LIVE_DB_NAME:
        raise ValueError(f"The Pi's login cannot be granted the live database '{mode.LIVE_DB_NAME}'.")
    out = [sql.SQL("REVOKE CONNECT ON DATABASE {} FROM PUBLIC, {};").format(sql.Identifier(d), sql.Identifier(role))
           for d in databases if d != target]
    out.append(sql.SQL("GRANT CONNECT ON DATABASE {} TO {};").format(sql.Identifier(target), sql.Identifier(role)))
    return out


def table_statements(role: str = PI_ROLE) -> List[sql.Composed]:
    """Grants inside the development copy: read and write its tables (it is only a copy), no DDL.

    Tables the owner creates later (card_hashes, prepared again after a refresh) get the same
    grants through default privileges, which belong to this database only.
    """
    r, owner = sql.Identifier(role), sql.Identifier(db.DB_USER)
    return [sql.SQL("GRANT USAGE ON SCHEMA public TO {};").format(r),
            sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO {};").format(r),
            sql.SQL("GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO {};").format(r),
            sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                    "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {};").format(owner, r),
            sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA public "
                    "GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO {};").format(owner, r)]


def grant_pi(target: str = mode.DEV_DB_NAME, role: str = PI_ROLE) -> None:
    """Lets `role` open `target` (and its tables) and no other database.

    Raises:
        ValueError: If `target` is the live database.
    """
    admin = _connect("postgres")
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute("SELECT datname FROM pg_database WHERE datallowconn;")
            databases = [r[0] for r in cur.fetchall()]
            for stmt in lockdown_statements(databases, target, role):
                cur.execute(stmt)
    finally:
        admin.close()
    conn = _connect(target)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for stmt in table_statements(role):
                cur.execute(stmt)
    finally:
        conn.close()


def create_pi_login(target: str = mode.DEV_DB_NAME, role: str = PI_ROLE) -> str:
    """Creates the Pi's login, or gives it a new password, and grants it `target` only.

    Returns:
        str: The new password (written to the Pi's .env, never printed).
    """
    password = secrets.token_urlsafe(24)
    admin = _connect("postgres")
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            verb = "ALTER" if role_exists(role) else "CREATE"
            cur.execute(sql.SQL(verb + " ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
                                "PASSWORD %s;").format(sql.Identifier(role)), (password,))
    finally:
        admin.close()
    grant_pi(target, role)
    return password


def pi_env(db_host: str, password: str, target: str = mode.DEV_DB_NAME, role: str = PI_ROLE) -> str:
    """The Pi's .env: the development copy, dev mode, the Pi's login and no ManaPool token."""
    lines = [
        "# Scanning station Pi (M3a): dev mode on the development copy. No ManaPool token until go-live.",
        "MTG_MODE=dev",
        f"DB_HOST={db_host}",
        f"DB_PORT={db.DB_PORT}",
        f"DB_NAME={target}",
        f"DB_USER={role}",
        f"DB_PASS={password}",
    ]
    agent = os.getenv("SCRYFALL_USER_AGENT", "").strip()
    if agent:
        lines.append(f"SCRYFALL_USER_AGENT={agent}")
    lines.append("# Camera for the station service: files:<deck folder> until the Camera Module 3, then pi")
    lines.append("STATION_CAMERA=files:dev/decks/NEO-40")
    return "\n".join(lines) + "\n"


def _print_db(label: str, name: str, info: Optional[Dict[str, Any]]) -> None:
    if info is None:
        print(f"{label}: {name} does not exist")
    elif "error" in info:
        print(f"{label}: {name}, {info['size']} ({info['error']})")
    else:
        print(f"{label}: {name}, {info['size']}: {info['rows']:,} inventory rows, {info['copies']:,} copies, "
              f"{info['mirror_cards']:,} mirror cards")


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description="Development copy of the live database")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status", help="Show the live database and the development copy")
    p_refresh = sub.add_parser("refresh", help="Copy the live database into the development database")
    p_refresh.add_argument("--target", default=mode.DEV_DB_NAME, help=f"Database to create (default {mode.DEV_DB_NAME})")
    p_refresh.add_argument("--replace", action="store_true", help="Drop and replace an existing copy")
    p_status = sub.choices["status"]
    p_status.add_argument("--target", default=mode.DEV_DB_NAME, help=f"Development database (default {mode.DEV_DB_NAME})")
    p_pi = sub.add_parser("pi-login", help=f"Create the Pi's login ({PI_ROLE}, dev copy only) and write its .env")
    p_pi.add_argument("--db-host", required=True, help="Address the Pi uses to reach this computer's database")
    p_pi.add_argument("--write-env", required=True, help="File to write the Pi's .env to (e.g. dev/pi.env)")
    p_pi.add_argument("--target", default=mode.DEV_DB_NAME, help=f"Development database (default {mode.DEV_DB_NAME})")
    args = parser.parse_args()

    if args.command == "pi-login":
        if not database_exists(args.target):
            print(f"Error: {args.target} does not exist; run refresh first.", file=sys.stderr)
            sys.exit(1)
        try:
            password = create_pi_login(args.target)
        except ValueError as e:
            print(f"Error: {e}", file=sys.stderr)
            sys.exit(1)
        os.makedirs(os.path.dirname(os.path.abspath(args.write_env)), exist_ok=True)
        fd = os.open(args.write_env, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(pi_env(args.db_host, password, args.target))
        print(f"Login {PI_ROLE} can open {args.target} only. The Pi's .env is in {args.write_env} "
              "(copy it to the Pi as .env; running this again changes the password).")
    elif args.command == "refresh":
        print(f"Copying {mode.LIVE_DB_NAME} into {args.target} (the live database is only read)...")
        try:
            info = refresh(args.target, replace=args.replace)
        except (ValueError, RuntimeError) as e:
            print(f"Error: {e}", file=sys.stderr)
            sys.exit(1)
        _print_db("Copy", args.target, info)
    else:
        _print_db("Live", mode.LIVE_DB_NAME, describe(mode.LIVE_DB_NAME))
        _print_db("Dev ", args.target, describe(args.target))
        print(f"Pi login {PI_ROLE}: {'exists' if role_exists(PI_ROLE) else 'not created (pi-login)'}")


if __name__ == "__main__":
    main()
