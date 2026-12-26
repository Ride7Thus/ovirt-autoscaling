"""
Database setup for `ovirt-autoscaling-setup db setup`.

Engine mode: a schema of its own inside the engine database, owned by a role of its own that
has no rights on the engine tables:

- the address comes from /etc/ovirt-engine/engine.conf.d/10-setup-database.conf;
- a local engine database (as engine-setup installs it) is prepared through psql as the
  postgres user: role, schema and pg_hba.conf lines like the ones engine-setup writes for the
  engine user; for a remote one the SQL is printed for its administrator;
- [DATABASE] url and schema go to conf.d/10-database.conf.

External mode: any PostgreSQL, MariaDB/MySQL or SQLite URL is written there as given.
"""
import os
import re
import secrets
import subprocess
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy.engine import URL, make_url

from ovirt_autoscaling import host

ENGINE_DB_CONFIG = Path("/etc/ovirt-engine/engine.conf.d/10-setup-database.conf")
ROLE = "ovirt_autoscaling"
SCHEMA = "ovirt_autoscaling"
CONF_NAME = "10-database.conf"
SERVICE_USER = SERVICE_GROUP = "ovirt-autoscaling"
LOCAL_HOSTS = {"", "localhost", "127.0.0.1", "::1"}
_NAME = re.compile(r"^[a-z_][a-z0-9_]*$")


class SetupError(Exception):
    """Setup cannot go on; the message says why and what to do"""


@dataclass(frozen=True)
class EngineDb:
    host: str
    port: int
    user: str
    password: str
    database: str
    secured: bool = False
    validation: bool = False

    @property
    def local(self) -> bool:
        return self.host in LOCAL_HOSTS


def parse_engine_config(text: str, prefix: str = "ENGINE") -> EngineDb:
    """
    KEY="value" lines as engine-setup writes them; it escapes ':' and '\\' in the password
    with a backslash
    """
    values = {}
    for line in text.splitlines():
        match = re.match(r'^\s*(\w+)="(.*)"\s*$', line)
        if match:
            values[match.group(1)] = re.sub(r"\\(.)", r"\1", match.group(2))

    def get(key, default=None):
        value = values.get(f"{prefix}_DB_{key}", default)
        if value is None:
            raise SetupError(f"{prefix}_DB_{key} is missing from the engine database configuration")
        return value

    return EngineDb(
        host=get("HOST"),
        port=int(get("PORT", "5432")),
        user=get("USER"),
        password=get("PASSWORD"),
        database=get("DATABASE"),
        secured=get("SECURED", "False").lower() == "true",
        validation=get("SECURED_VALIDATION", "False").lower() == "true",
    )


def read_engine_config(path: Path = ENGINE_DB_CONFIG) -> EngineDb:
    try:
        return parse_engine_config(host.path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise SetupError(f"{path} not found: is this the engine host? Use --url for a database of its own") from None


def _check_name(name: str) -> str:
    if not _NAME.match(name):
        raise SetupError(f"'{name}' is not a plain lower-case SQL name")
    return name


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def provision_sql(database: str, password: str, role: str = ROLE, schema: str = SCHEMA,
                  engine_user: str | None = None) -> str:
    """
    Idempotent: creates or updates the role, creates the schema; run in `database` by a superuser.

    engine_user (the owner of the engine database) becomes a member of the role: engine-backup
    dumps the whole database as that user, and its restore sets the owners of the tables back.
    A restore without owners (engine-backup --provision-db) leaves the schema to engine_user:
    a re-run gives the schema and its tables and sequences back to the role.
    """
    role, schema = _check_name(role), _check_name(schema)
    db = _ident(database)
    sql = f"""\
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN
        CREATE ROLE {role} LOGIN PASSWORD {_literal(password)};
    ELSE
        ALTER ROLE {role} LOGIN PASSWORD {_literal(password)};
    END IF;
END
$$;
GRANT CONNECT ON DATABASE {db} TO {role};
CREATE SCHEMA IF NOT EXISTS {schema} AUTHORIZATION {role};
REVOKE ALL ON SCHEMA {schema} FROM PUBLIC;
ALTER SCHEMA {schema} OWNER TO {role};
DO $$
DECLARE
    item record;
BEGIN
    FOR item IN
        SELECT c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '{schema}' AND c.relkind IN ('r', 'S', 'v', 'p')
          AND pg_get_userbyid(c.relowner) <> '{role}'
          AND NOT (c.relkind = 'S' AND EXISTS (
              SELECT FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ('a', 'i')))
    LOOP
        EXECUTE format('ALTER %s %I.%I OWNER TO {role}',
                       CASE item.relkind WHEN 'S' THEN 'SEQUENCE' WHEN 'v' THEN 'VIEW' ELSE 'TABLE' END,
                       '{schema}', item.relname);
    END LOOP;
END
$$;
"""
    if engine_user:
        sql += f"GRANT {role} TO {_ident(engine_user)};\n"
    return sql


def pg_hba_with_role(text: str, database: str, engine_user: str, role: str = ROLE) -> str | None:
    """
    pg_hba.conf with password access of `role` to `database`, like engine-setup grants it to the
    engine user (same addresses and method, before the other host lines); None if it has it
    """
    lines = text.splitlines()

    def fields(line):
        return line.split("#", 1)[0].split()

    if any(f[:3] == ["host", database, role] for f in map(fields, lines)):
        return None
    methods = [f[4] for f in map(fields, lines) if len(f) >= 5 and f[:3] == ["host", database, engine_user]]
    method = methods[0] if methods else "scram-sha-256"
    ours = [f"{'host':7} {database:15} {role:15} {address:23} {method}" for address in ("0.0.0.0/0", "::0/0")]
    first_host = next((i for i, line in enumerate(lines) if fields(line)[:1] == ["host"]), len(lines))
    return "\n".join(lines[:first_host] + ours + lines[first_host:]) + "\n"


def run_psql(sql: str, database: str = "postgres") -> str:
    """psql as the postgres user (the local engine database); the SQL goes through stdin"""
    result = subprocess.run(
        host.command(["runuser", "-u", "postgres", "--",
                      "psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", database]),
        input=sql, capture_output=True, text=True,
    )
    if result.returncode != 0:
        raise SetupError(f"psql failed: {result.stderr.strip()}")
    return result.stdout.strip()


def engine_url(db: EngineDb, password: str, role: str = ROLE) -> URL:
    query = {}
    if db.secured:
        query["ssl"] = "verify-full" if db.validation else "require"
    return URL.create("postgresql", username=role, password=password, host=db.host or "localhost",
                      port=db.port, database=db.database, query=query)


def conf_path(conf_dir: Path) -> Path:
    return conf_dir / "conf.d" / CONF_NAME


def existing_password(conf_dir: Path, role: str = ROLE) -> str | None:
    """The password of `role` in a database configuration written before, so a re-run keeps it"""
    from ovirt_autoscaling import config

    path = conf_path(conf_dir)
    if not path.exists():
        return None
    url = config.load([path], environ={})["DATABASE_URL"]
    try:
        parsed = make_url(url)
    except Exception:
        return None
    return parsed.password if parsed.username == role else None


def render_url(url: URL | str) -> str:
    url = make_url(url) if isinstance(url, str) else url
    return url.render_as_string(hide_password=False)


def write_database_conf(conf_dir: Path, url: URL | str, schema: str | None = None) -> Path:
    """conf.d/10-database.conf, readable by root and the service group only (it holds a password)"""
    lines = ["# Written by ovirt-autoscaling-setup db setup", "[DATABASE]", f"url = {render_url(url)}"]
    if schema:
        lines.append(f"schema = {schema}")
    return write_private_conf(conf_path(conf_dir), lines)


def write_private_conf(path: Path, lines: list[str]) -> Path:
    """A conf.d file readable by root and the service group only (it may hold a password)"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o640)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(path, 0o640)
    gid = host.group_id(SERVICE_GROUP)
    if gid is not None:
        try:
            os.chown(path, -1, gid)
        except PermissionError:
            pass  # not root
    return path


@dataclass
class EnginePlan:
    """What `db setup --engine` does; sql is for the administrator of a remote database"""
    url: URL
    schema: str
    sql: str
    local: bool


def plan_engine(db: EngineDb, conf_dir: Path) -> EnginePlan:
    password = existing_password(conf_dir) or secrets.token_urlsafe(24)
    return EnginePlan(engine_url(db, password), SCHEMA, provision_sql(db.database, password, engine_user=db.user),
                      db.local)


def prepare_local_engine_db(db: EngineDb, plan: EnginePlan, psql=run_psql) -> None:
    """Role, schema and pg_hba.conf of the local engine database (as root)"""
    psql(plan.sql, db.database)
    hba = host.path(psql("SHOW hba_file;"))
    updated = pg_hba_with_role(hba.read_text(encoding="utf-8"), db.database, db.user)
    if updated is not None:
        hba.write_text(updated, encoding="utf-8")
        psql("SELECT pg_reload_conf();")
