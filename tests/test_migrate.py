"""db/migrate.py: `alembic upgrade head` that also takes a database with a revision from elsewhere"""
import asyncio
import uuid
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

import config
from db import migrate
from tests.conftest import TEST_DATABASE_URL, requires_db

ROOT = Path(__file__).resolve().parent.parent


def _migration(revision):
    return next((ROOT / "alembic" / "versions").glob(f"{revision}_*.py"))


def test_created_objects_reads_upgrade_only():
    assert migrate.created_objects(_migration("5d1f0c8a7e42")) == {("instance", "termination_requested")}
    initial = migrate.created_objects(_migration("75f5457c69be"))
    assert {("autoscaling_group", "naming_template"), ("scaling_rule", "threshold"),
            ("autoscaling_timer", "group_id")} <= initial
    assert ("instance", "provisioned") not in initial


async def _execute(url, *statements):
    engine = create_async_engine(url, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as conn:
            for statement in statements:
                await conn.execute(text(statement))
    finally:
        await engine.dispose()


@pytest.fixture
def database(monkeypatch):
    """An empty database of its own, which DATABASE_URL points to"""
    name = f"migrate_{uuid.uuid4().hex[:8]}"
    asyncio.run(_execute(TEST_DATABASE_URL, f'CREATE DATABASE "{name}"'))
    url = make_url(TEST_DATABASE_URL).set(database=name).render_as_string(hide_password=False)
    monkeypatch.setattr(config, "DATABASE_URL", url)
    monkeypatch.chdir(ROOT)
    # alembic/env.py would load the logging setup of alembic.ini, which disables the loggers of other tests
    monkeypatch.setattr("logging.config.fileConfig", lambda *args, **kwargs: None)
    yield url
    asyncio.run(_execute(TEST_DATABASE_URL, f'DROP DATABASE "{name}" WITH (FORCE)'))


def _state(url):
    return asyncio.run(migrate._read_state(url))


def _head():
    return ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()


@requires_db
def test_unknown_revision_is_stamped_from_the_schema(database):
    """lon2: a single initial migration generated on the host, with everything up to cbb4e00bd076"""
    command.upgrade(Config("alembic.ini"), "cbb4e00bd076")
    asyncio.run(_execute(database, "UPDATE alembic_version SET version_num = '35c68715c330'"))
    migrate.migrate()
    tables, revisions = _state(database)
    assert revisions == {_head()}
    assert "termination_requested" in tables["instance"]


@requires_db
def test_tables_without_alembic_version(database):
    command.upgrade(Config("alembic.ini"), "a2361c95bf4b")
    asyncio.run(_execute(database, "DROP TABLE alembic_version"))
    migrate.migrate()
    tables, revisions = _state(database)
    assert revisions == {_head()}
    assert "soft_scale_down_enabled" in tables["autoscaling_group"]
    assert {"provisioned_at", "termination_requested"} <= tables["instance"]


@requires_db
def test_empty_and_current_databases_are_upgraded(database):
    migrate.migrate()
    migrate.migrate()
    assert _state(database)[1] == {_head()}


@requires_db
def test_schema_of_no_revision_stops(database):
    asyncio.run(_execute(database, "CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY)",
                         "INSERT INTO alembic_version VALUES ('0123456789ab')"))
    with pytest.raises(SystemExit):
        migrate.migrate()
    assert _state(database) == ({}, {"0123456789ab"})
