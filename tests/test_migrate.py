"""
The migration on every supported database, `db upgrade` refusing 1.x databases, and
`db import` copying their data (1.x ran on PostgreSQL only)
"""
import asyncio
import uuid
from datetime import datetime, timezone

import pytest
from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import select, text
from sqlalchemy.pool import NullPool

from ovirt_autoscaling import config
from ovirt_autoscaling.db import migrate
from ovirt_autoscaling.db.database import async_url, make_engine
from ovirt_autoscaling.db.importer import ImportFailed, import_database
from ovirt_autoscaling.db.models import AutoScalingGroup, AutoScalingTimer, Instance, ScalingRule
from ovirt_autoscaling.db.setup import SetupError
from tests.conftest import TEST_DATABASE_URL, requires_db


def _backend():
    return async_url(TEST_DATABASE_URL).get_backend_name() if TEST_DATABASE_URL else None


requires_postgres = pytest.mark.skipif(_backend() != "postgresql", reason="1.x databases are PostgreSQL")


async def _execute(url, *statements, autocommit=False):
    options = {"isolation_level": "AUTOCOMMIT"} if autocommit else {}
    engine = make_engine(url, schema="", poolclass=NullPool, **options)
    try:
        async with engine.connect() as conn:
            for statement in statements:
                await conn.execute(text(statement))
            if not autocommit:
                await conn.commit()
    finally:
        await engine.dispose()


@pytest.fixture
def new_database(tmp_path):
    """Factory of empty databases of the TEST_DATABASE_URL server (SQLite: files); dropped afterwards"""
    drops = []

    def create(backend=None):
        backend = backend or _backend()
        if backend == "sqlite":
            return f"sqlite+aiosqlite:///{tmp_path / f'{uuid.uuid4().hex[:8]}.db'}"
        name = f"migrate_{uuid.uuid4().hex[:8]}"
        quoted = f"`{name}`" if backend in ("mysql", "mariadb") else f'"{name}"'
        asyncio.run(_execute(TEST_DATABASE_URL, f"CREATE DATABASE {quoted}", autocommit=True))
        drops.append(f"DROP DATABASE {quoted}" + (" WITH (FORCE)" if backend == "postgresql" else ""))
        return async_url(TEST_DATABASE_URL).set(database=name).render_as_string(hide_password=False)

    yield create
    for drop in drops:
        asyncio.run(_execute(TEST_DATABASE_URL, drop, autocommit=True))


@pytest.fixture
def database(new_database, monkeypatch):
    """An empty database of its own, which [DATABASE] url points to"""
    url = new_database()
    monkeypatch.setattr(config, "DATABASE_URL", url)
    return url


def _state(url):
    return asyncio.run(migrate._read_state(url))


def _head():
    return ScriptDirectory.from_config(migrate.alembic_config()).get_current_head()


def test_there_is_a_single_migration():
    script = ScriptDirectory.from_config(migrate.alembic_config())
    assert [r.revision for r in script.walk_revisions()] == [_head()]


@requires_db
def test_migration_builds_the_schema_of_the_models_and_goes_back(database):
    cfg = migrate.alembic_config()
    migrate.migrate()
    migrate.migrate()  # nothing to do
    command.check(cfg)  # raises when the migrated schema differs from ovirt_autoscaling/db/models.py
    command.downgrade(cfg, "base")
    assert _state(database)[0] == {}
    command.upgrade(cfg, "head")
    assert _state(database)[1] == {_head()}


@requires_db
def test_unknown_revision_is_refused(database):
    asyncio.run(_execute(database, "CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY)",
                         "INSERT INTO alembic_version VALUES ('b7e41c2d9a63')"))
    with pytest.raises(SetupError, match="db import"):
        migrate.migrate()
    assert _state(database) == ({}, {"b7e41c2d9a63"})


@requires_postgres
def test_postgres_schema_holds_the_tables_and_the_revision(database, monkeypatch):
    """[DATABASE] schema: the tables of the engine database stay apart from the engine's own"""
    asyncio.run(_execute(database, "CREATE SCHEMA ovirt_autoscaling"))
    monkeypatch.setattr(config, "DATABASE_SCHEMA", "ovirt_autoscaling")
    migrate.migrate()
    command.check(migrate.alembic_config())

    async def tables_by_schema():
        engine = make_engine(database, schema="", poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                rows = await conn.execute(text(
                    "SELECT table_schema, table_name FROM information_schema.tables "
                    "WHERE table_schema IN ('public', 'ovirt_autoscaling')"
                ))
                return {(schema, table) for schema, table in rows}
        finally:
            await engine.dispose()

    found = asyncio.run(tables_by_schema())
    assert ("ovirt_autoscaling", "alembic_version") in found
    assert ("ovirt_autoscaling", "instance") in found
    assert not {table for schema, table in found if schema == "public"}


# ---------------------------------------------------------------------------
# db import from 1.x
# ---------------------------------------------------------------------------

PROFILE, GROUP, RULE, INSTANCE, VM = (uuid.uuid4() for _ in range(5))


def v1_schema(latest: bool = True) -> list[str]:
    """The 1.x schema: its last revision, or an early one (before termination_requested and Kubernetes)"""
    later_group = ", kubernetes_node boolean NOT NULL, vm_cpu integer, vm_ram integer" if latest else ""
    later_instance = ", termination_requested varchar" if latest else ""
    return [
        "CREATE TABLE alembic_version (version_num varchar(32) PRIMARY KEY)",
        f"INSERT INTO alembic_version VALUES ('{'b7e41c2d9a63' if latest else 'cbb4e00bd076'}')",
        "CREATE TABLE cluster_configuration_profile (id uuid PRIMARY KEY, cpu_max integer NOT NULL, "
        "ram_max integer NOT NULL, created_at timestamp NOT NULL DEFAULT now(), "
        "updated_at timestamp NOT NULL DEFAULT now())",
        "CREATE TABLE autoscaling_group (id uuid PRIMARY KEY, name varchar NOT NULL, template_id uuid NOT NULL, "
        "marked_for_deletion boolean NOT NULL, cluster_configuration_profile_id uuid NOT NULL "
        "REFERENCES cluster_configuration_profile(id), min_size integer NOT NULL, max_size integer NOT NULL, "
        "desired_capacity integer NOT NULL, naming_template varchar NOT NULL, "
        "created_at timestamp NOT NULL DEFAULT now(), updated_at timestamp NOT NULL DEFAULT now(), "
        f"ansible_role varchar NOT NULL, soft_scale_down_enabled boolean NOT NULL{later_group})",
        "CREATE TABLE autoscaling_timer (group_id uuid PRIMARY KEY REFERENCES autoscaling_group(id) "
        "ON DELETE CASCADE, not_before_up timestamptz, not_before_down timestamptz, "
        "updated_at timestamptz NOT NULL DEFAULT now())",
        "CREATE TABLE instance (id uuid PRIMARY KEY, instance_id uuid NOT NULL, status varchar NOT NULL, "
        "autoscaling_group_id uuid REFERENCES autoscaling_group(id) ON DELETE CASCADE, "
        "created_at timestamp NOT NULL DEFAULT now(), updated_at timestamp NOT NULL DEFAULT now(), "
        f"provisioned boolean NOT NULL, provisioned_at timestamptz{later_instance})",
        "CREATE TABLE scaling_rule (id uuid PRIMARY KEY, metric_name varchar NOT NULL, "
        "comparison_operator varchar NOT NULL, adjustment_type varchar NOT NULL, "
        "adjustment_value integer NOT NULL, evaluation_period integer NOT NULL, threshold numeric NOT NULL, "
        "scaling_rule_type varchar NOT NULL, created_at timestamp NOT NULL DEFAULT now(), "
        "updated_at timestamp NOT NULL DEFAULT now(), "
        "autoscaling_group_id uuid NOT NULL REFERENCES autoscaling_group(id))",
        f"INSERT INTO cluster_configuration_profile (id, cpu_max, ram_max) VALUES ('{PROFILE}', 64, 256)",
        "INSERT INTO autoscaling_group (id, name, template_id, marked_for_deletion, cluster_configuration_profile_id, "
        "min_size, max_size, desired_capacity, naming_template, ansible_role, soft_scale_down_enabled"
        f"{', kubernetes_node, vm_cpu' if latest else ''}) VALUES ('{GROUP}', 'runners', gen_random_uuid(), false, "
        f"'{PROFILE}', 1, 5, 2, 'runner', 'tvbs-runner', true{', true, 8' if latest else ''})",
        "INSERT INTO scaling_rule (id, metric_name, comparison_operator, adjustment_type, adjustment_value, "
        "evaluation_period, threshold, scaling_rule_type, autoscaling_group_id) "
        f"VALUES ('{RULE}', 'cpu', '>', 'absolute', 1, 3, 72.5, 'step', '{GROUP}')",
        "INSERT INTO instance (id, instance_id, status, autoscaling_group_id, provisioned, provisioned_at) "
        f"VALUES ('{INSTANCE}', '{VM}', 'up', '{GROUP}', true, '2026-12-01 10:00:00+00')",
        f"INSERT INTO autoscaling_timer (group_id, not_before_down) VALUES ('{GROUP}', '2026-12-01 11:00:00+00')",
    ]


async def _read_target():
    engine = make_engine(poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            group = (await conn.execute(select(AutoScalingGroup.__table__))).one()
            rule = (await conn.execute(select(ScalingRule.__table__))).one()
            instance = (await conn.execute(select(Instance.__table__))).one()
            timer = (await conn.execute(select(AutoScalingTimer.__table__))).one()
            return group, rule, instance, timer
    finally:
        await engine.dispose()


@requires_postgres
@pytest.mark.parametrize("latest", [True, False])
@pytest.mark.parametrize("target", ["postgresql", "sqlite"])
def test_import_copies_a_1x_database(new_database, monkeypatch, latest, target):
    source = new_database("postgresql")
    asyncio.run(_execute(source, *v1_schema(latest)))
    monkeypatch.setattr(config, "DATABASE_URL", new_database(target))
    migrate.migrate()

    dry = asyncio.run(import_database(source, dry_run=True))
    assert dry["rows"]["instance"] == 1
    result = asyncio.run(import_database(source))

    assert result["rows"] == {"cluster_configuration_profile": 1, "autoscaling_group": 1, "scaling_rule": 1,
                              "instance": 1, "autoscaling_timer": 1}
    assert result["dropped"] == {"autoscaling_group": ["ansible_role"]}
    group, rule, instance, timer = asyncio.run(_read_target())
    assert (group.id, group.name, group.desired_capacity, group.tags) == (GROUP, "runners", 2, {})
    assert (group.kubernetes_node, group.vm_cpu) == ((True, 8) if latest else (False, None))
    assert (rule.id, rule.threshold) == (RULE, 72.5)
    assert (instance.id, instance.instance_id, instance.provisioned) == (INSTANCE, VM, True)
    assert instance.provisioned_at == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    assert instance.termination_requested is None
    assert timer.not_before_down == datetime(2026, 12, 1, 11, tzinfo=timezone.utc)

    # a second import would duplicate the groups
    with pytest.raises(ImportFailed, match="not empty"):
        asyncio.run(import_database(source))


@requires_postgres
def test_import_refuses_a_database_of_something_else(new_database, monkeypatch):
    source = new_database("postgresql")
    asyncio.run(_execute(source, "CREATE TABLE vms (id uuid PRIMARY KEY)"))
    monkeypatch.setattr(config, "DATABASE_URL", new_database("sqlite"))
    migrate.migrate()
    with pytest.raises(ImportFailed, match="ovirt-autoscaling database"):
        asyncio.run(import_database(source))
