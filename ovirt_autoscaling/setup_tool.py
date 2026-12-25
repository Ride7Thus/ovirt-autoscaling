"""
`ovirt-autoscaling-setup`: installation tasks.

    ovirt-autoscaling-setup db setup --engine          tables in a schema of the engine database
    ovirt-autoscaling-setup db setup --url URL         a database of its own (postgresql, mariadb, mysql, sqlite)
    ovirt-autoscaling-setup db upgrade                 bring the database to the newest migration
    ovirt-autoscaling-setup db import --from URL       copy the data of a 1.x database

`db setup` writes conf.d/10-database.conf and applies the migrations.
"""
import argparse
import asyncio
import os
import sys
from pathlib import Path

from ovirt_autoscaling import config


def _apply(url, schema) -> None:
    """Use the database just configured in this process and migrate it"""
    from ovirt_autoscaling.db import migrate

    config.DATABASE_URL = url.render_as_string(hide_password=False) if hasattr(url, "render_as_string") else url
    config.DATABASE_SCHEMA = schema
    migrate.migrate()


def _warn_environment() -> None:
    overrides = [f"OVIRT_AUTOSCALING__DATABASE__{key}" for key in ("URL", "SCHEMA")
                 if f"OVIRT_AUTOSCALING__DATABASE__{key}" in os.environ]
    if overrides:
        print(f"Note: {', '.join(overrides)} in the environment override the file just written", file=sys.stderr)


def db_setup_engine(args) -> int:
    from ovirt_autoscaling.db import setup

    engine_db = setup.read_engine_config(Path(args.engine_config))
    plan = setup.plan_engine(engine_db, config.CONF_DIR)
    if args.print_sql or not plan.local:
        print(f"-- Run as a superuser in the database {engine_db.database} on {engine_db.host}:{engine_db.port}")
        print(plan.sql)
        print(f"-- and allow password access of {setup.ROLE} to {engine_db.database} in pg_hba.conf, "
              f"like the engine user {engine_db.user} has it")
        if args.print_sql:
            return 0
    else:
        setup.prepare_local_engine_db(engine_db, plan)

    path = setup.write_database_conf(config.CONF_DIR, plan.url, plan.schema)
    print(f"Wrote {path}")
    _warn_environment()
    if not plan.local:
        print("Run `ovirt-autoscaling-setup db upgrade` once the SQL above has been applied")
        return 0
    _apply(plan.url, plan.schema)
    print(f"The tables are in the schema {plan.schema} of the engine database {engine_db.database}")
    return 0


def db_setup_url(args) -> int:
    from ovirt_autoscaling.db import setup
    from ovirt_autoscaling.db.database import async_url

    async_url(args.url)  # rejects unsupported databases before anything is written
    if args.url.startswith("sqlite"):
        from sqlalchemy.engine import make_url

        database = make_url(args.url).database
        if database:
            Path(database).parent.mkdir(parents=True, exist_ok=True)
    path = setup.write_database_conf(config.CONF_DIR, args.url, args.schema)
    print(f"Wrote {path}")
    _warn_environment()
    _apply(args.url, args.schema)
    return 0


def db_import(args) -> int:
    from ovirt_autoscaling.db.importer import import_database

    result = asyncio.run(import_database(args.source, dry_run=args.dry_run))
    verb = "Would import" if args.dry_run else "Imported"
    print(f"{verb}: " + ", ".join(f"{table}: {count}" for table, count in result["rows"].items()))
    for table, columns in result["dropped"].items():
        print(f"Dropped columns of {table}: {', '.join(columns)}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ovirt-autoscaling-setup", description=__doc__.split("\n")[1])
    commands = parser.add_subparsers(dest="command", required=True)
    db = commands.add_parser("db", help="database tasks").add_subparsers(dest="db_command", required=True)

    setup = db.add_parser("setup", help="choose the database, prepare it and apply the migrations")
    where = setup.add_mutually_exclusive_group(required=True)
    where.add_argument("--engine", action="store_true", help="a schema of its own in the engine database")
    where.add_argument("--url", help="a database of its own, e.g. mariadb://user:password@host/ovirt_autoscaling")
    setup.add_argument("--schema", help="with --url, PostgreSQL only: schema of the tables")
    setup.add_argument("--engine-config", default=None, help="engine database configuration "
                       "(default /etc/ovirt-engine/engine.conf.d/10-setup-database.conf)")
    setup.add_argument("--print-sql", action="store_true",
                       help="with --engine: only print the SQL that prepares the engine database")

    db.add_parser("upgrade", help="bring the database to the newest migration")

    imp = db.add_parser("import", help="copy the data of a 1.x database into the configured (empty) one")
    imp.add_argument("--from", dest="source", required=True, help="URL of the 1.x database (PostgreSQL)")
    imp.add_argument("--dry-run", action="store_true", help="read and check only, write nothing")

    args = parser.parse_args(argv)
    from ovirt_autoscaling.db.importer import ImportFailed
    from ovirt_autoscaling.db.setup import ENGINE_DB_CONFIG, SetupError

    try:
        if args.db_command == "setup" and args.engine:
            args.engine_config = args.engine_config or str(ENGINE_DB_CONFIG)
            return db_setup_engine(args)
        if args.db_command == "setup":
            return db_setup_url(args)
        if args.db_command == "import":
            return db_import(args)
        from ovirt_autoscaling.db import migrate

        migrate.migrate()
        return 0
    except (SetupError, ImportFailed, ValueError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
