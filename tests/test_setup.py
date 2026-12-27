"""ovirt-autoscaling-setup db: engine database configuration, SQL, pg_hba.conf, config file, CLI"""
import asyncio
import logging
import os
import stat
import subprocess
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.pool import NullPool

from ovirt_autoscaling import config, host, setup_tool
from ovirt_autoscaling.db import migrate, setup
from ovirt_autoscaling.db.database import async_url, make_engine
from tests.test_migrate import _execute, _head, new_database, requires_postgres  # noqa: F401 - fixture

ENGINE_CONF = '''\
ENGINE_DB_HOST="localhost"
ENGINE_DB_PORT="5432"
ENGINE_DB_USER="engine"
ENGINE_DB_PASSWORD="se\\:cr\\\\et"
ENGINE_DB_DATABASE="engine"
ENGINE_DB_SECURED="False"
ENGINE_DB_SECURED_VALIDATION="False"
ENGINE_DB_DRIVER="org.postgresql.Driver"
ENGINE_DB_URL="jdbc:postgresql://localhost:5432/engine?sslfactory=org.postgresql.ssl.NonValidatingFactory"
'''

PG_HBA = """\
# TYPE  DATABASE        USER            ADDRESS                 METHOD
local   all             all                                     peer
host    engine          engine          0.0.0.0/0               md5
host    engine          engine          ::0/0                   md5
host    all             all             127.0.0.1/32            ident
"""


def test_engine_configuration_is_parsed_like_engine_setup_writes_it():
    db = setup.parse_engine_config(ENGINE_CONF)
    assert db == setup.EngineDb("localhost", 5432, "engine", "se:cr\\et", "engine")
    assert db.local
    remote = setup.parse_engine_config(ENGINE_CONF.replace('"localhost"', '"db.example.com"')
                                       .replace('SECURED="False"', 'SECURED="True"'))
    assert not remote.local and remote.secured
    assert setup.engine_url(remote, "pw").query == {"ssl": "require"}
    with pytest.raises(setup.SetupError, match="ENGINE_DB_DATABASE"):
        setup.parse_engine_config(ENGINE_CONF.replace("ENGINE_DB_DATABASE", "X"))


def test_pg_hba_gets_lines_for_the_role_like_the_engine_user_once():
    updated = setup.pg_hba_with_role(PG_HBA, "engine", "engine")
    lines = updated.splitlines()
    ours = [line.split() for line in lines if "ovirt_autoscaling" in line]
    assert ours == [["host", "engine", "ovirt_autoscaling", "0.0.0.0/0", "md5"],
                    ["host", "engine", "ovirt_autoscaling", "::0/0", "md5"]]
    # before every other host line, so the ident line does not catch it
    assert lines.index(next(line for line in lines if "ovirt_autoscaling" in line)) == 2
    assert setup.pg_hba_with_role(updated, "engine", "engine") is None


def test_sql_rejects_odd_names_and_quotes_the_password():
    sql = setup.provision_sql("engine", "it's")
    assert "PASSWORD 'it''s'" in sql
    with pytest.raises(setup.SetupError):
        setup.provision_sql("engine", "x", role="bad; DROP")


def test_database_conf_is_private_and_kept_password_is_reused(tmp_path):
    db = setup.parse_engine_config(ENGINE_CONF)
    first = setup.plan_engine(db, tmp_path)
    path = setup.write_database_conf(tmp_path, first.url, first.schema)
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    values = config.load([path], environ={})
    assert values["DATABASE_SCHEMA"] == "ovirt_autoscaling"
    assert make_url(values["DATABASE_URL"]).username == "ovirt_autoscaling"
    # a second run does not change the password the running service uses
    assert setup.plan_engine(db, tmp_path).url.password == first.url.password


def test_setup_url_writes_the_configuration_and_migrates_sqlite(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    # the command switches this process to the new database: restored after the test
    monkeypatch.setattr(config, "DATABASE_URL", config.DATABASE_URL)
    monkeypatch.setattr(config, "DATABASE_SCHEMA", config.DATABASE_SCHEMA)
    db_file = tmp_path / "lib" / "autoscaling.db"
    assert setup_tool.main(["db", "setup", "--url", f"sqlite:///{db_file}"]) == 0
    assert db_file.exists()
    written = config.load([tmp_path / "etc" / "conf.d" / "10-database.conf"], environ={})
    assert written["DATABASE_URL"] == f"sqlite:///{db_file}"
    assert asyncio.run(migrate._read_state(f"sqlite:///{db_file}"))[1] == {_head()}


def test_setup_url_rejects_other_databases(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(config, "CONF_DIR", tmp_path)
    assert setup_tool.main(["db", "setup", "--url", "oracle://x@y/z"]) == 1
    assert "Unsupported database" in capsys.readouterr().err
    assert not (tmp_path / "conf.d").exists()


def test_print_sql_for_the_engine_database(tmp_path, monkeypatch, capsys):
    conf = tmp_path / "10-setup-database.conf"
    conf.write_text(ENGINE_CONF)
    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    assert setup_tool.main(["db", "setup", "--engine", "--engine-config", str(conf), "--print-sql"]) == 0
    out = capsys.readouterr().out
    assert "CREATE SCHEMA IF NOT EXISTS ovirt_autoscaling AUTHORIZATION ovirt_autoscaling" in out
    # engine-backup runs pg_dump as the engine user
    assert 'GRANT ovirt_autoscaling TO "engine";' in out
    assert not (tmp_path / "etc" / "conf.d").exists()


def test_local_engine_database_without_postgres_user_is_left_to_its_administrator(tmp_path, monkeypatch, capsys):
    """e.g. the database in a container of its own: only SQL on stdout, the configuration is written"""
    root = fake_host(tmp_path / "host", monkeypatch)  # a postgres user, but no server socket
    (root / "etc" / "passwd").write_text("root:x:0:0::/root:/bin/sh\npostgres:x:26:26::/var/lib/pgsql:/bin/sh\n")
    conf = root / setup.ENGINE_DB_CONFIG.relative_to("/")
    conf.parent.mkdir(parents=True)
    conf.write_text(ENGINE_CONF)
    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: pytest.fail("psql must not run"))
    assert setup_tool.main(["db", "setup", "--engine"]) == 0
    out, err = capsys.readouterr()
    assert out.startswith("-- Run as a superuser") and "Wrote" not in out
    assert "CREATE ROLE ovirt_autoscaling" in out and "db upgrade" in err
    written = config.load([tmp_path / "etc" / "conf.d" / "10-database.conf"], environ={})
    assert make_url(written["DATABASE_URL"]).password in out


def test_db_upgrade_shows_what_the_migrations_log(monkeypatch, capsys):
    """alembic's NullHandler kept the warnings of the migrations (groups renamed) from the admin"""
    monkeypatch.setattr(logging.getLogger(), "handlers", [])
    migration = logging.getLogger("alembic.runtime.migration")
    level = migration.level

    def upgrade():
        migration.info("Running upgrade 9c4e7a2d5b18 -> 4a7c9e2b6d58")
        migration.warning("Renaming the autoscaling group 9bc2 from web to web-9bc2")

    monkeypatch.setattr(migrate, "migrate", upgrade)
    monkeypatch.setattr(setup_tool, "_encrypt_secrets", lambda: None)
    try:
        assert setup_tool.main(["db", "upgrade"]) == 0
    finally:
        migration.setLevel(level)
    err = capsys.readouterr().err
    assert "INFO: Running upgrade 9c4e7a2d5b18 -> 4a7c9e2b6d58" in err
    assert "WARNING: Renaming the autoscaling group 9bc2 from web to web-9bc2" in err


def test_metrics_setup_writes_the_source(tmp_path, monkeypatch, capsys):
    from tests.test_dwh import DWH_CONF

    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    written = tmp_path / "etc" / "conf.d" / "20-metrics.conf"

    assert setup_tool.main(["metrics", "--prometheus", "http://prometheus:9090"]) == 0
    values = config.load([written], environ={})
    assert (values["METRICS_SOURCE"], values["PROMETHEUS_URL"]) == ("prometheus", "http://prometheus:9090")

    dwh_conf = tmp_path / "10-setup-dwh-database.conf"
    dwh_conf.write_text(DWH_CONF)
    assert setup_tool.main(["metrics", "--dwh", "--dwh-config", str(dwh_conf), "--no-check"]) == 0
    values = config.load([written], environ={})
    assert values["METRICS_SOURCE"] == "dwh"
    url = make_url(values["DWH_URL"])
    assert (url.username, url.password, url.host) == ("ovirt_engine_history", "p:ss", "dwh.example.com")
    assert stat.S_IMODE(written.stat().st_mode) == 0o640

    assert setup_tool.main(["metrics", "--dwh", "--dwh-config", str(tmp_path / "none.conf")]) == 1
    assert "is DWH installed" in capsys.readouterr().err


def fake_host(root: Path, monkeypatch) -> Path:
    """A host root as the container packages mount it at /host: the setup reads and runs there"""
    (root / "tmp").mkdir(parents=True)
    (root / "etc").mkdir()
    (root / "etc" / "group").write_text(f"root:x:0:\novirt-autoscaling:x:{os.getgid()}:\n")
    tool = root / setup_tool.SSO_TOOL.lstrip("/")
    tool.parent.mkdir(parents=True)
    tool.touch()
    monkeypatch.setenv(host.HOST_ROOT_ENV, str(root))
    return root


def test_host_paths_and_commands(tmp_path, monkeypatch):
    monkeypatch.delenv(host.HOST_ROOT_ENV, raising=False)
    assert host.path("/etc/group") == Path("/etc/group")
    assert host.command(["psql"]) == ["psql"]
    root = fake_host(tmp_path / "host", monkeypatch)
    assert host.path("/etc/group") == root / "etc" / "group"
    assert host.command(["psql", "-At"]) == ["chroot", str(root), "psql", "-At"]
    assert host.group_id("ovirt-autoscaling") == os.getgid()
    assert host.group_id("nobody-here") is None


def test_sso_client_is_registered_once(tmp_path, monkeypatch, capsys):
    root = fake_host(tmp_path / "host", monkeypatch)
    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    monkeypatch.setattr(config, "OVIRT_URL", "https://engine.example.com/ovirt-engine/api")
    calls = []

    def tool(cmd, **kwargs):
        calls.append(cmd)
        output = next(arg.split("=", 1)[1] for arg in cmd if arg.startswith("--conf-file-name="))
        with open(str(root) + output, "w") as f:  # the tool runs chrooted to the host
            f.write("SSO_CLIENT_ID=ovirt-autoscaling\nSSO_CLIENT_SECRET=s3cr3t\nSSO_CLIENT_CERTIFICATE_FILE=x\n")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", tool)
    assert setup_tool.main(["sso"]) == 0
    assert calls[0][:3] == ["chroot", str(root), setup_tool.SSO_TOOL]
    assert "--callback-prefix-url=https://engine.example.com/ovirt-autoscaling-api/" in calls[0]
    assert "--client-id=ovirt-autoscaling" in calls[0]
    assert not any((root / "tmp").iterdir())
    written = tmp_path / "etc" / "conf.d" / "30-auth.conf"
    values = config.load([written], environ={})
    assert (values["AUTH_SSO_CLIENT_ID"], values["AUTH_SSO_CLIENT_SECRET"]) == ("ovirt-autoscaling", "s3cr3t")
    assert stat.S_IMODE(written.stat().st_mode) == 0o640
    assert written.stat().st_gid == os.getgid()

    # a new secret would not reach an engine that used the client: only with --force
    assert setup_tool.main(["sso"]) == 0 and len(calls) == 1
    assert "registered already" in capsys.readouterr().out
    assert setup_tool.main(["sso", "--force"]) == 0 and len(calls) == 2
    assert "restart ovirt-engine" in capsys.readouterr().out

    def failing(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 1, "", "Parameter required but not found: client-id")

    monkeypatch.setattr(subprocess, "run", failing)
    assert setup_tool.main(["sso", "--force"]) == 1
    assert "Parameter required" in capsys.readouterr().err


@requires_postgres
def test_metrics_setup_checks_the_dwh_database_first(new_database, tmp_path, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setattr(config, "CONF_DIR", tmp_path)
    url = new_database()  # no vm_samples_history
    assert setup_tool.main(["metrics", "--dwh", "--dwh-url", url]) == 1
    assert "Cannot read vm_samples_history" in capsys.readouterr().err
    assert not (tmp_path / "conf.d" / "20-metrics.conf").exists()

    from tests.test_dwh import SAMPLES_DDL

    asyncio.run(_execute(url, SAMPLES_DDL))
    assert setup_tool.main(["metrics", "--dwh", "--dwh-url", url]) == 0
    assert config.load([tmp_path / "conf.d" / "20-metrics.conf"], environ={})["DWH_URL"] == url


async def _run_script(url, sql):
    """A multi-statement script as psql runs it (simple query protocol), as the test superuser"""
    import asyncpg

    conn = await asyncpg.connect(make_url(url).set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        await conn.execute(sql)
    finally:
        await conn.close()


@requires_postgres
def test_engine_database_role_gets_its_schema_only(new_database, tmp_path, monkeypatch):  # noqa: F811
    """The SQL run as a superuser, then the migrations as the role: tables in its schema, engine tables closed"""
    engine_url = new_database("postgresql")
    database = make_url(engine_url).database
    asyncio.run(_execute(engine_url, "CREATE TABLE vds (id integer)"))  # an engine table
    db = setup.EngineDb("localhost", 0, "engine", "x", database)
    role = f"asg_{uuid.uuid4().hex[:8]}"
    engine_user = f"eng_{uuid.uuid4().hex[:8]}"
    password = "pa:ss@w/rd"
    try:
        asyncio.run(_run_script(engine_url, setup.provision_sql(database, password, role=role, schema=role)))
        url = async_url(engine_url).set(username=role, password=password).render_as_string(hide_password=False)
        monkeypatch.setattr(config, "DATABASE_URL", url)
        monkeypatch.setattr(config, "DATABASE_SCHEMA", role)
        migrate.migrate()

        async def check():
            engine = make_engine(url, poolclass=NullPool)
            try:
                async with engine.connect() as conn:
                    tables = {r[0] for r in await conn.execute(text(
                        f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{role}'"))}
                    with pytest.raises(Exception, match="permission denied"):
                        await conn.execute(text("SELECT * FROM public.vds"))
                    return tables
            finally:
                await engine.dispose()

        assert {"autoscaling_group", "instance", "alembic_version"} <= asyncio.run(check())
        assert setup.engine_url(db, password, role).password == password
        # idempotent
        asyncio.run(_run_script(engine_url, setup.provision_sql(database, password, role=role, schema=role)))

        # engine-backup dumps as the engine user: it is a member of the role and reads the schema
        asyncio.run(_execute(engine_url, f"CREATE ROLE {engine_user} NOLOGIN"))
        asyncio.run(_run_script(engine_url, setup.provision_sql(database, password, role=role, schema=role,
                                                                engine_user=engine_user)))

        async def as_engine():
            engine = make_engine(async_url(engine_url), poolclass=NullPool)
            try:
                async with engine.begin() as conn:
                    await conn.execute(text(f"SET ROLE {engine_user}"))
                    return (await conn.execute(text(f"SELECT count(*) FROM {role}.alembic_version"))).scalar()
            finally:
                await engine.dispose()

        assert asyncio.run(as_engine()) == 1
        # a restore without owners leaves the schema to the engine user; a re-run gives it back
        asyncio.run(_run_script(engine_url, f"""
            ALTER SCHEMA {role} OWNER TO {engine_user};
            ALTER TABLE {role}.instance OWNER TO {engine_user};
            ALTER TABLE {role}.alembic_version OWNER TO {engine_user};
        """))
        asyncio.run(_run_script(engine_url, setup.provision_sql(database, password, role=role, schema=role,
                                                                engine_user=engine_user)))

        async def owners():
            engine = make_engine(async_url(engine_url), poolclass=NullPool)
            try:
                async with engine.connect() as conn:
                    rows = await conn.execute(text(
                        "SELECT DISTINCT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n "
                        f"ON n.oid = c.relnamespace WHERE n.nspname = '{role}' AND c.relkind IN ('r', 'S')"))
                    schema_owner = (await conn.execute(text(
                        f"SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = '{role}'"))).scalar()
                    return {r[0] for r in rows}, schema_owner
            finally:
                await engine.dispose()

        assert asyncio.run(owners()) == ({role}, role)
    finally:
        asyncio.run(_run_script(engine_url, f"""
            DROP SCHEMA IF EXISTS {role} CASCADE;
            DROP ROLE IF EXISTS {engine_user};
            DO $$ BEGIN
                IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN
                    REVOKE ALL ON DATABASE "{database}" FROM {role};
                    DROP ROLE {role};
                END IF;
            END $$;
        """))
