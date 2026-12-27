"""
`ovirt-autoscaling-setup`: installation tasks.

    ovirt-autoscaling-setup db setup --engine          tables in a schema of the engine database
    ovirt-autoscaling-setup db setup --url URL         a database of its own (postgresql, mariadb, mysql, sqlite)
    ovirt-autoscaling-setup db upgrade                 bring the database to the newest migration
    ovirt-autoscaling-setup db import --from URL       copy the data of a 1.x database
    ovirt-autoscaling-setup metrics --dwh              cpu / ram of the VMs from oVirt DWH
    ovirt-autoscaling-setup metrics --prometheus URL   cpu / ram from Prometheus (libvirt exporter)
    ovirt-autoscaling-setup sso                        register the SSO client of the API (engine host)
    ovirt-autoscaling-setup engine-user [--rotate]     an engine user of its own (engine host)
    ovirt-autoscaling-setup secrets key               create the key of the secrets in the database
    ovirt-autoscaling-setup secrets encrypt [--rotate] encrypt them now (with the first key)

`db setup` writes conf.d/10-database.conf and applies the migrations; `metrics` writes
conf.d/20-metrics.conf; `sso` conf.d/30-auth.conf; `engine-user` conf.d/40-ovirt.conf and engine.secret.
"""
import argparse
import asyncio
import logging
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from ovirt_autoscaling import config


def _apply(url, schema) -> None:
    """Use the database just configured in this process and migrate it"""
    from ovirt_autoscaling.db import migrate

    config.DATABASE_URL = url.render_as_string(hide_password=False) if hasattr(url, "render_as_string") else url
    config.DATABASE_SCHEMA = schema
    migrate.migrate()
    _encrypt_secrets()


def _encrypt_secrets() -> None:
    """After the migrations: the secrets 2.0 stored in the clear are encrypted"""
    from ovirt_autoscaling import secret_box

    try:
        changed = asyncio.run(secret_box.encrypt_database())
    except secret_box.SecretKeyError as e:
        print(f"Warning: the secrets in the database are not encrypted: {e}. "
              "The service encrypts them at its start once the key exists", file=sys.stderr)
        return
    if changed:
        print(f"Encrypted {changed} secret(s) stored in the clear")


def secrets_key(args) -> int:
    from ovirt_autoscaling import host, secret_box
    from ovirt_autoscaling.db.setup import SERVICE_USER

    path = secret_box.key_file()
    ids = host.user_ids(SERVICE_USER) if os.geteuid() == 0 else None
    if not secret_box.create_key_file(path, gid=ids[1] if ids else None):
        print(f"{path} exists, it is kept")
        return 0
    print(f"Wrote {path}: copy it to every host of the service on this database and keep it with the backups")
    return 0


def secrets_encrypt(args) -> int:
    from ovirt_autoscaling import secret_box

    changed = asyncio.run(secret_box.encrypt_database(rotate=args.rotate))
    print(f"Encrypted {changed} secret(s)")
    return 0


def _warn_environment() -> None:
    overrides = [f"OVIRT_AUTOSCALING__DATABASE__{key}" for key in ("URL", "SCHEMA")
                 if f"OVIRT_AUTOSCALING__DATABASE__{key}" in os.environ]
    if overrides:
        print(f"Note: {', '.join(overrides)} in the environment override the file just written", file=sys.stderr)


def db_setup_engine(args) -> int:
    from ovirt_autoscaling.db import setup

    from ovirt_autoscaling import host

    engine_db = setup.read_engine_config(Path(args.engine_config))
    plan = setup.plan_engine(engine_db, config.CONF_DIR)
    # a database on this host is prepared through psql as postgres if its server runs here (its
    # socket); one in a container of its own is prepared by its administrator, as a remote one
    by_psql = plan.local and host.user_ids("postgres") is not None and any(
        host.path(f"{directory}/.s.PGSQL.{engine_db.port}").exists()
        for directory in ("/run/postgresql", "/var/run/postgresql", "/tmp")
    )
    if args.print_sql or not by_psql:
        # the SQL alone on stdout: `... | psql` applies it
        print(f"-- Run as a superuser in the database {engine_db.database} on {engine_db.host}:{engine_db.port}")
        print(plan.sql)
        print(f"Allow password access of {setup.ROLE} to {engine_db.database} in pg_hba.conf, "
              f"like the engine user {engine_db.user} has it", file=sys.stderr)
        if args.print_sql:
            return 0
    else:
        setup.prepare_local_engine_db(engine_db, plan)

    path = setup.write_database_conf(config.CONF_DIR, plan.url, plan.schema)
    print(f"Wrote {path}", file=sys.stderr if not by_psql else sys.stdout)
    _warn_environment()
    if not by_psql:
        print("Run `ovirt-autoscaling-setup db upgrade` once the SQL above has been applied", file=sys.stderr)
        return 0
    _apply(plan.url, plan.schema)
    print(f"The tables are in the schema {plan.schema} of the engine database {engine_db.database}; "
          "restart ovirt-autoscaling to use it")
    return 0


def db_setup_url(args) -> int:
    from ovirt_autoscaling.db import setup
    from ovirt_autoscaling.db.database import async_url

    async_url(args.url)  # rejects unsupported databases before anything is written
    database = None
    if args.url.startswith("sqlite"):
        from sqlalchemy.engine import make_url

        database = make_url(args.url).database
        if database:
            Path(database).parent.mkdir(parents=True, exist_ok=True)
    path = setup.write_database_conf(config.CONF_DIR, args.url, args.schema)
    print(f"Wrote {path}")
    _warn_environment()
    _apply(args.url, args.schema)
    if database:
        _give_to_service(database)
    return 0


def _give_to_service(database: str) -> None:
    """The SQLite file created by root belongs to the service user, who writes it"""
    from ovirt_autoscaling import host
    from ovirt_autoscaling.db.setup import SERVICE_USER

    ids = host.user_ids(SERVICE_USER)
    if ids is None or os.geteuid() != 0:
        return
    for name in (database, f"{database}-wal", f"{database}-shm"):
        if os.path.exists(name):
            os.chown(name, *ids)


def db_import(args) -> int:
    from ovirt_autoscaling.db.importer import import_database

    result = asyncio.run(import_database(args.source, dry_run=args.dry_run))
    verb = "Would import" if args.dry_run else "Imported"
    print(f"{verb}: " + ", ".join(f"{table}: {count}" for table, count in result["rows"].items()))
    for table, columns in result["dropped"].items():
        print(f"Dropped columns of {table}: {', '.join(columns)}")
    for rule in result["skipped_rules"]:
        print(f"Skipped the scaling rule {rule['id']} of the group {rule['group']}: {rule['metric']} "
              "(Kubernetes requests are no longer read)")
    for group in result["renamed_groups"]:
        print(f"Renamed the group {group['id']} from {group['from']} to {group['to']}: group names are unique")
    return 0


METRICS_CONF_NAME = "20-metrics.conf"


async def _check_dwh(url) -> None:
    from ovirt_autoscaling.metrics.dwh import DwhSource

    source = DwhSource(url)
    try:
        await source.check()
    finally:
        await source.close()


def metrics_setup(args) -> int:
    from ovirt_autoscaling.db import setup

    if args.prometheus:
        lines = ["[METRICS]", "source = prometheus", "", "[PROMETHEUS]", f"url = {args.prometheus}"]
    else:
        if args.dwh_url:
            url = args.dwh_url
        else:
            from ovirt_autoscaling.metrics.dwh import dwh_url, read_dwh_config

            url = dwh_url(read_dwh_config([args.dwh_config]) if args.dwh_config else read_dwh_config())
        if not args.no_check:
            try:
                asyncio.run(_check_dwh(url))
            except Exception as e:
                raise setup.SetupError(f"Cannot read vm_samples_history of the DWH database: {e}") from None
        lines = ["[METRICS]", "source = dwh", "", "[DWH]", f"url = {setup.render_url(url)}"]

    path = setup.write_private_conf(config.CONF_DIR / "conf.d" / METRICS_CONF_NAME,
                                    ["# Written by ovirt-autoscaling-setup metrics", *lines])
    print(f"Wrote {path}; restart ovirt-autoscaling to use it")
    if any(name.startswith(("OVIRT_AUTOSCALING__METRICS__", "OVIRT_AUTOSCALING__DWH__")) for name in os.environ):
        print("Note: OVIRT_AUTOSCALING__METRICS__* / __DWH__* in the environment override the file just written",
              file=sys.stderr)
    return 0


SSO_TOOL = "/usr/bin/ovirt-register-sso-client-tool"
AUTH_CONF_NAME = "30-auth.conf"
ENGINE_CA = "/etc/pki/ovirt-engine/ca.pem"


def _default_callback_prefix() -> str | None:
    from urllib.parse import urlsplit

    host = urlsplit(config.OVIRT_URL or "").hostname
    return f"https://{host}/ovirt-autoscaling-api/" if host else None


def register_sso_client(client_id: str, ca_file: str, callback_prefix: str) -> str:
    """Registers the client in the engine database (on the engine host, as root); returns its secret"""
    from ovirt_autoscaling import host
    from ovirt_autoscaling.db.setup import SetupError

    if not host.path(SSO_TOOL).exists():
        raise SetupError(f"{SSO_TOOL} not found: run this on the engine host")
    # the tool runs on the host: its output file is named as the host sees it
    with tempfile.TemporaryDirectory(prefix="ovirt-autoscaling-sso-", dir=host.path("/tmp")) as tmp:
        output = Path(tmp) / "sso-client.conf"
        host_output = f"/tmp/{Path(tmp).name}/sso-client.conf"
        result = subprocess.run(host.command([
            SSO_TOOL, f"--client-id={client_id}", f"--client-ca-location={ca_file}",
            f"--callback-prefix-url={callback_prefix}", f"--conf-file-name={host_output}",
        ]), capture_output=True, text=True)
        if result.returncode != 0 or not output.exists():
            raise SetupError(f"{SSO_TOOL} failed: {(result.stderr or result.stdout).strip()}")
        for line in output.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "SSO_CLIENT_SECRET" and value.strip():
                return value.strip()
    raise SetupError(f"{SSO_TOOL} wrote no SSO_CLIENT_SECRET")


def sso_setup(args) -> int:
    from ovirt_autoscaling.db.setup import SetupError, write_private_conf

    path = config.CONF_DIR / "conf.d" / AUTH_CONF_NAME
    if path.exists() and not args.force:
        existing = config.load([path], environ={})
        if existing["AUTH_SSO_CLIENT_SECRET"]:
            print(f"The SSO client {existing['AUTH_SSO_CLIENT_ID']} is registered already ({path}); "
                  "--force registers it again")
            return 0
    callback = args.callback_prefix_url or _default_callback_prefix()
    if not callback:
        raise SetupError("[OVIRT] url is not set: give --callback-prefix-url https://<engine>/ovirt-autoscaling-api/")

    secret = register_sso_client(args.client_id, args.client_ca_location, callback)
    write_private_conf(path, ["# Written by ovirt-autoscaling-setup sso", "[AUTH]",
                              f"sso-client-id = {args.client_id}", f"sso-client-secret = {secret}"])
    print(f"Registered the SSO client {args.client_id}; wrote {path}")
    if args.force:
        print("The engine keeps the old secret of a client it has used: restart ovirt-engine")
    print("Restart ovirt-autoscaling to use it")
    return 0


def _admin_password(args) -> str:
    import getpass

    if args.admin_password_file:
        from ovirt_autoscaling import host

        lines = host.path(args.admin_password_file).read_text(encoding="utf-8").splitlines()
        return lines[0].strip() if lines else ""
    if sys.stdin.isatty():
        return getpass.getpass(f"Password of {args.admin_user}: ")
    return sys.stdin.readline().strip()


def engine_user_setup(args) -> int:
    import ovirtsdk4 as sdk

    from ovirt_autoscaling import engine_user as eu
    from ovirt_autoscaling import host

    url = args.engine_url or config.OVIRT_URL
    if not url:
        raise eu.EngineUserError("[OVIRT] url is not set (ovirt-autoscaling-prepare writes it when the service "
                                 "starts): give --engine-url https://<engine>/ovirt-engine/api")
    ca_file = args.ca_file or config.OVIRT_CA_FILE or str(host.path(ENGINE_CA))
    secret = config.CONF_DIR / eu.SECRET_NAME

    # the administrator is checked before anything changes
    connection = eu.connect(url, args.admin_user, _admin_password(args), ca_file)
    try:
        password = None
        if not eu.aaa_user_exists():
            eu.aaa_add_user()
            print(f"Added the user {eu.USER} to the profile {eu.PROFILE}")
            password = eu.new_password()
        elif args.rotate or not secret.exists():
            password = eu.new_password()
        if password:
            # the new password is on disk before the user gets it, and in place right after
            pending = secret.with_name(secret.name + ".new")
            eu.write_secret(pending, password)
            try:
                valid_to = eu.aaa_set_password(password)
            except eu.EngineUserError:
                pending.unlink(missing_ok=True)
                raise
            os.replace(pending, secret)
            print(f"Set a new password of {eu.PRINCIPAL}, valid until {valid_to:%Y-%m-%d} "
                  f"(--rotate sets another); wrote {secret}")
        else:
            print(f"{eu.PRINCIPAL} keeps its password ({secret}); --rotate sets a new one")
        try:
            changes = eu.configure_engine(connection)
        except sdk.Error as e:
            raise eu.EngineUserError(f"The engine refused: {e}") from None
    finally:
        connection.close()

    if changes.user_added:
        print(f"Added {eu.PRINCIPAL} to the engine")
    if changes.role_added:
        print(f"Added the role {eu.ROLE} ({len(eu.PERMITS)} permits)")
    if changes.permits_added or changes.permits_removed:
        print(f"Role {eu.ROLE}: added {', '.join(changes.permits_added) or 'no permits'}; "
              f"removed {', '.join(changes.permits_removed) or 'none'}")
    if changes.permission_added:
        print(f"Gave {eu.PRINCIPAL} the role {eu.ROLE} on the system")

    written = eu.write_conf(config.CONF_DIR, secret)
    if written["backup"]:
        print(f"Kept the former {written['path'].name} as {written['backup']}")
    print(f"Wrote {written['path']}")
    if written["provider_account"]:
        print(f"ovirt-provider-ovn is still asked as {written['provider_account']} ([LOAD_BALANCING] in "
              f"{written['path'].name}): only the provider's admin may change OVN, see the README")
    for other in eu.other_password_settings(config.CONF_DIR, written["path"]):
        print(f"Warning: {other} sets [OVIRT] password too, which conflicts with password-file: remove it",
              file=sys.stderr)
    print("Restart ovirt-autoscaling to use it")
    return 0


def _show_log() -> None:
    """
    Warnings, and the steps of the migrations, go to stderr. Without a handler they were lost:
    alembic puts a NullHandler on its logger, so the warnings of a migration (groups renamed,
    policies deleted) never reached the last-resort handler of Python.
    """
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
        root.addHandler(handler)
    logging.getLogger("alembic.runtime.migration").setLevel(logging.INFO)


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

    metrics = commands.add_parser("metrics", help="choose where the cpu / ram of the VMs come from")
    source = metrics.add_mutually_exclusive_group(required=True)
    source.add_argument("--dwh", action="store_true", help="oVirt DWH (ovirt_engine_history.vm_samples_history)")
    source.add_argument("--prometheus", metavar="URL", help="Prometheus with the libvirt exporter metrics")
    metrics.add_argument("--dwh-url", help="with --dwh: PostgreSQL URL of the DWH database "
                         "(default: from the engine's 10-setup-dwh-database.conf)")
    metrics.add_argument("--dwh-config", help="with --dwh: DWH database configuration written by engine-setup "
                         "(default /etc/ovirt-engine/engine.conf.d/10-setup-dwh-database.conf)")
    metrics.add_argument("--no-check", action="store_true", help="with --dwh: do not try the database first")

    sso = commands.add_parser("sso", help="register the SSO client the API checks tokens with (on the engine host)")
    sso.add_argument("--client-id", default="ovirt-autoscaling")
    sso.add_argument("--client-ca-location", default=ENGINE_CA, help=f"default {ENGINE_CA}")
    sso.add_argument("--callback-prefix-url", help="default https://<host of [OVIRT] url>/ovirt-autoscaling-api/")
    sso.add_argument("--force", action="store_true", help="register again with a new secret")

    user = commands.add_parser("engine-user", help="an engine user of the service's own, "
                               "ovirt-autoscaling@internal with the role AutoscalingService (on the engine host)")
    user.add_argument("--admin-user", default="admin@internal", help="the administrator who creates it")
    user.add_argument("--admin-password-file", help="first line: the administrator's password "
                      "(default: asked for, or read from stdin)")
    user.add_argument("--engine-url", help="default [OVIRT] url")
    user.add_argument("--ca-file", help=f"default [OVIRT] ca-file, else {ENGINE_CA}")
    user.add_argument("--rotate", action="store_true", help="give the user a new password")

    secrets = commands.add_parser("secrets", help="the key of the secrets stored in the database") \
        .add_subparsers(dest="secrets_command", required=True)
    secrets.add_parser("key", help="create the key file ([DATABASE] secret-key-file) if it does not exist")
    encrypt = secrets.add_parser("encrypt", help="encrypt the secrets stored in the clear")
    encrypt.add_argument("--rotate", action="store_true",
                         help="also encrypt the encrypted ones again with the first key of the file")

    args = parser.parse_args(argv)
    _show_log()
    from ovirt_autoscaling.db.importer import ImportFailed
    from ovirt_autoscaling.db.setup import ENGINE_DB_CONFIG, SetupError
    from ovirt_autoscaling.engine_user import EngineUserError
    from ovirt_autoscaling.secret_box import SecretKeyError

    try:
        if args.command == "secrets":
            return secrets_key(args) if args.secrets_command == "key" else secrets_encrypt(args)
        if args.command == "metrics":
            return metrics_setup(args)
        if args.command == "sso":
            return sso_setup(args)
        if args.command == "engine-user":
            return engine_user_setup(args)
        if args.db_command == "setup" and args.engine:
            args.engine_config = args.engine_config or str(ENGINE_DB_CONFIG)
            return db_setup_engine(args)
        if args.db_command == "setup":
            return db_setup_url(args)
        if args.db_command == "import":
            return db_import(args)
        from ovirt_autoscaling.db import migrate

        migrate.migrate()
        _encrypt_secrets()
        return 0
    except (SetupError, ImportFailed, SecretKeyError, EngineUserError, ValueError, OSError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
