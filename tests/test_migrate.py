"""
The migration on every supported database, `db upgrade` refusing 1.x databases, and
`db import` copying their data (1.x ran on PostgreSQL only)
"""
import asyncio
import gc
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import NullPool

from ovirt_autoscaling import config
from ovirt_autoscaling.api.schemas import ClusterProfile
from ovirt_autoscaling.db import migrate
from ovirt_autoscaling.db.database import async_url, make_engine
from ovirt_autoscaling.db.importer import ImportFailed, import_database
from ovirt_autoscaling.db.models import (
    AutoScalingGroup,
    AutoScalingTimer,
    ClusterConfigurationProfile,
    Instance,
    LaunchTemplate,
    LaunchTemplateVersion,
    ScalingRule,
)
from ovirt_autoscaling.db.setup import SetupError
from ovirt_autoscaling.db.types import db_ago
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


INITIAL = "0a1f6c2e9d40"  # 2.0 starts here: the 1.x migrations are squashed into it
LAUNCH_TEMPLATES = "5c8d3b7a1f24"
LIFECYCLE = "8e4b1d6c2a07"
LOAD_BALANCING = "3d7f2a9c6e15"
INSTANCE_REFRESH = "6b2e9f4a8c31"
INSTANCE_METADATA = "9c4e7a2d5b18"
NO_KUBERNETES = "4a7c9e2b6d58"
GROUP_NETWORKS = "7e3a1c9d5f42"
INSTANCE_DISKS = "2f8b6d4e1a73"
GROUP_AFFINITY = "b3f1d7a95e28"
SUSPENDED_PROCESSES = "d4a9c6e2f718"


def test_the_migrations_form_one_line_from_the_squashed_initial_one():
    script = ScriptDirectory.from_config(migrate.alembic_config())
    assert [r.revision for r in script.walk_revisions()] == [SUSPENDED_PROCESSES, GROUP_AFFINITY, INSTANCE_DISKS,
                                                             GROUP_NETWORKS, NO_KUBERNETES, INSTANCE_METADATA,
                                                             INSTANCE_REFRESH, LOAD_BALANCING, LIFECYCLE,
                                                             LAUNCH_TEMPLATES, INITIAL]
    assert _head() == SUSPENDED_PROCESSES


@requires_db
def test_launch_template_migration_makes_v1_of_every_group_and_goes_back(database):
    """Groups of before launch templates keep launching what they did, and their instances keep their rows"""
    cfg = migrate.alembic_config()
    command.upgrade(cfg, INITIAL)
    groups = {"runners": (uuid.uuid4(), uuid.uuid4(), 8, 16), "web": (uuid.uuid4(), uuid.uuid4(), None, None),
              "web ": (uuid.uuid4(), uuid.uuid4(), None, 4)}
    vm = uuid.uuid4()
    statements = [f"INSERT INTO cluster_configuration_profile (id, cpu_max, ram_max) VALUES ('{_db_uuid(PROFILE)}', 64, 256)"]
    for name, (group_id, template_id, cpu, ram) in groups.items():
        statements.append(
            "INSERT INTO autoscaling_group (id, name, template_id, marked_for_deletion, scaling_mode, tags, "
            "soft_scale_down_enabled, kubernetes_node, vm_cpu, vm_ram, cluster_configuration_profile_id, min_size, "
            f"max_size, desired_capacity, naming_template) VALUES ('{_db_uuid(group_id)}', '{name.strip()}', "
            f"'{_db_uuid(template_id)}', false, 'metrics', '{{}}', true, false, {_sql(cpu)}, {_sql(ram)}, "
            f"'{_db_uuid(PROFILE)}', 1, 3, 1, 'vm')"
        )
    statements.append(
        "INSERT INTO instance (id, instance_id, status, provisioned, autoscaling_group_id) VALUES "
        f"('{_db_uuid(uuid.uuid4())}', '{_db_uuid(vm)}', 'up', true, '{_db_uuid(groups['runners'][0])}')"
    )
    asyncio.run(_execute(database, *statements))

    command.upgrade(cfg, "head")
    command.check(cfg)

    async def read():
        engine = make_engine(database, poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                templates = {row.id: row for row in await conn.execute(select(LaunchTemplate.__table__))}
                versions = {row.launch_template_id: row for row in await conn.execute(
                    select(LaunchTemplateVersion.__table__))}
                group_rows = (await conn.execute(select(AutoScalingGroup.__table__))).all()
                instance = (await conn.execute(select(Instance.__table__))).one()
                return templates, versions, group_rows, instance
        finally:
            await engine.dispose()

    templates, versions, group_rows, instance = asyncio.run(read())
    assert len(templates) == len(versions) == 3
    by_id = {row.id: row for row in group_rows}
    names = set()
    for name, (group_id, template_id, cpu, ram) in groups.items():
        group = by_id[group_id]
        assert group.launch_template_version == "$Default"
        template = templates[group.launch_template_id]
        version = versions[template.id]
        assert (template.default_version, template.latest_version, version.version_number) == (1, 1, 1)
        assert (version.template_id, version.cpu, version.memory_gb) == (template_id, cpu, ram)
        assert (version.vnic_profiles, version.custom_properties, version.tags) == ([], [], {})
        names.add(template.name)
    # two groups named alike get launch templates of different names
    assert "runners" in names and "web" in names and len(names) == 3
    assert instance.instance_id == vm  # SQLite: the table copies did not cascade to the instances
    assert (instance.launch_template_id, instance.launch_template_version) == (
        by_id[groups["runners"][0]].launch_template_id, 1)
    # the lifecycle migration: the state follows from status and provisioned
    assert (instance.lifecycle_state, instance.protected_from_scale_in) == ("InService", False)
    assert all(row.termination_notice_seconds == 120 for row in group_rows)

    command.downgrade(cfg, INITIAL)

    async def read_back():
        engine = make_engine(database, poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                rows = await conn.execute(text("SELECT id, template_id, vm_cpu, vm_ram FROM autoscaling_group"))
                return {_py_uuid(row[0]): (_py_uuid(row[1]), row[2], row[3]) for row in rows}
        finally:
            await engine.dispose()

    assert asyncio.run(read_back()) == {group_id: (template_id, cpu, ram)
                                        for group_id, template_id, cpu, ram in groups.values()}
    assert set(_state(database)[0]) == {"cluster_configuration_profile", "autoscaling_group", "scaling_rule",
                                        "instance", "autoscaling_timer", "controller_lease"}


def _db_uuid(value: uuid.UUID) -> str:
    """A UUID as the database stores it: native on PostgreSQL, 32 hex characters elsewhere"""
    return str(value) if _backend() == "postgresql" else value.hex


def _py_uuid(value) -> uuid.UUID:
    return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))


def _sql(value) -> str:
    return "NULL" if value is None else str(value)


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

PROFILE, GROUP, RULE, INSTANCE, VM, TEMPLATE = (uuid.uuid4() for _ in range(6))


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
        f"{', kubernetes_node, vm_cpu' if latest else ''}) VALUES ('{GROUP}', 'runners', '{TEMPLATE}', false, "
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
            version = (await conn.execute(select(LaunchTemplateVersion.__table__))).one()
            return group, rule, instance, timer, version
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

    assert result["rows"] == {"launch_template": 1, "launch_template_version": 1,
                              "cluster_configuration_profile": 1, "autoscaling_group": 1, "scaling_rule": 1,
                              "instance": 1, "autoscaling_timer": 1}
    assert result["dropped"] == {"autoscaling_group": ["ansible_role", "kubernetes_node"] if latest
                                 else ["ansible_role"]}
    assert (result["skipped_rules"], result["renamed_groups"]) == ([], [])
    group, rule, instance, timer, version = asyncio.run(_read_target())
    assert (group.id, group.name, group.desired_capacity, group.tags) == (GROUP, "runners", 2, {})
    # what the group launched is version 1 of its own launch template
    assert (group.launch_template_id, group.launch_template_version) == (version.launch_template_id, "$Default")
    assert (version.version_number, version.template_id) == (1, TEMPLATE)
    assert version.cpu == (8 if latest else None)
    assert (rule.id, rule.threshold) == (RULE, 72.5)
    assert (instance.id, instance.instance_id, instance.provisioned) == (INSTANCE, VM, True)
    assert (instance.launch_template_id, instance.launch_template_version) == (version.launch_template_id, 1)
    assert instance.provisioned_at == datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
    assert instance.termination_requested is None
    assert timer.not_before_down == datetime(2026, 12, 1, 11, tzinfo=timezone.utc)

    # a second import would duplicate the groups
    with pytest.raises(ImportFailed, match="not empty"):
        asyncio.run(import_database(source))


@requires_postgres
@pytest.mark.parametrize("target", ["postgresql", "sqlite"])
def test_import_renames_namesakes_and_skips_rules_on_kubernetes_requests(new_database, monkeypatch, target):
    source = new_database("postgresql")
    older, newer = uuid.uuid4(), uuid.uuid4()
    asyncio.run(_execute(source, *v1_schema(), *(
        "INSERT INTO autoscaling_group (id, name, template_id, marked_for_deletion, cluster_configuration_profile_id, "
        "min_size, max_size, desired_capacity, naming_template, ansible_role, soft_scale_down_enabled, "
        f"kubernetes_node, created_at) VALUES ('{group_id}', 'runners', '{TEMPLATE}', false, '{PROFILE}', 1, 5, 2, "
        f"'runner', '', true, true, '{created}')"
        # after GROUP of v1_schema(), made now
        for group_id, created in ((newer, "2099-01-02 10:00:00"), (older, "2099-01-01 10:00:00"))
    ), "INSERT INTO scaling_rule (id, metric_name, comparison_operator, adjustment_type, adjustment_value, "
       "evaluation_period, threshold, scaling_rule_type, autoscaling_group_id) "
       f"VALUES ('{uuid.uuid4()}', 'cpu_requests', '>', 'absolute', 1, 3, 80, 'step', '{older}')"))
    monkeypatch.setattr(config, "DATABASE_URL", new_database(target))
    migrate.migrate()

    result = asyncio.run(import_database(source))

    # GROUP is the oldest: it keeps the name
    assert result["renamed_groups"] == [
        {"id": str(older), "from": "runners", "to": f"runners-{str(older)[:8]}"},
        {"id": str(newer), "from": "runners", "to": f"runners-{str(newer)[:8]}"},
    ]
    assert [rule["metric"] for rule in result["skipped_rules"]] == ["cpu_requests"]
    assert result["rows"]["scaling_rule"] == 1

    async def names():
        engine = make_engine(poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                return {row.id: row.name for row in await conn.execute(select(AutoScalingGroup.__table__))}
        finally:
            await engine.dispose()

    assert asyncio.run(names()) == {GROUP: "runners", older: f"runners-{str(older)[:8]}",
                                    newer: f"runners-{str(newer)[:8]}"}


def _insert_1x_group(group_id, name: str, created: str) -> str:
    """A group as the squashed initial revision has it"""
    return ("INSERT INTO autoscaling_group (id, name, template_id, marked_for_deletion, scaling_mode, tags, "
            "soft_scale_down_enabled, kubernetes_node, cluster_configuration_profile_id, min_size, max_size, "
            f"desired_capacity, naming_template, created_at) VALUES ('{_db_uuid(group_id)}', '{name}', "
            f"'{_db_uuid(uuid.uuid4())}', false, 'metrics', '{{}}', true, true, '{_db_uuid(PROFILE)}', 1, 3, 1, "
            f"'vm', '{created}')")


@requires_db
def test_unique_names_migration_renames_namesakes_and_drops_kubernetes(database, caplog):
    """The oldest of the groups named alike keeps the name; the rules on Kubernetes requests go"""
    cfg = migrate.alembic_config()
    command.upgrade(cfg, INITIAL)
    a, b, c, d, e, f = sorted((uuid.uuid4() for _ in range(6)), key=str)
    rules = {"cpu": uuid.uuid4(), "cpu_requests": uuid.uuid4(), "ram_requests": uuid.uuid4()}
    case_only = _backend() in ("mysql", "mariadb")  # MySQL compares names without case: Web is web
    statements = [
        f"INSERT INTO cluster_configuration_profile (id, cpu_max, ram_max) VALUES ('{_db_uuid(PROFILE)}', 64, 256)",
        _insert_1x_group(c, "web", "2026-12-01 10:00:00"),
        _insert_1x_group(a, "web", "2026-12-02 10:00:00"),
        _insert_1x_group(b, "web", "2026-12-02 10:00:00"),   # same time as a: by id
        # takes the name a would get: a gets its whole id
        _insert_1x_group(d, f"web-{str(a)[:8]}", "2026-12-03 10:00:00"),
        _insert_1x_group(e, "Web", "2026-12-04 10:00:00"),
        _insert_1x_group(f, "batch", "2026-12-05 10:00:00"),
    ] + [
        "INSERT INTO scaling_rule (id, metric_name, comparison_operator, adjustment_type, adjustment_value, "
        "evaluation_period, threshold, scaling_rule_type, autoscaling_group_id) "
        f"VALUES ('{_db_uuid(rule_id)}', '{metric}', '>', 'absolute', 1, 3, 80, 'step', '{_db_uuid(f)}')"
        for metric, rule_id in rules.items()
    ]
    asyncio.run(_execute(database, *statements))

    with caplog.at_level("WARNING"):
        command.upgrade(cfg, "head")
    command.check(cfg)

    async def read():
        engine = make_engine(database, poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                groups = {row.id: row.name for row in await conn.execute(select(AutoScalingGroup.__table__))}
                rule_ids = {row.id for row in await conn.execute(select(ScalingRule.__table__))}
                return groups, rule_ids
        finally:
            await engine.dispose()

    groups, rule_ids = asyncio.run(read())
    assert groups == {
        c: "web", a: f"web-{a}", b: f"web-{str(b)[:8]}", d: f"web-{str(a)[:8]}",
        e: f"Web-{str(e)[:8]}" if case_only else "Web", f: "batch",
    }
    assert rule_ids == {rules["cpu"]}
    log = caplog.text
    assert f"from web to web-{a}" in log and "cpu_requests" in log and "ram_requests" in log

    command.downgrade(cfg, INSTANCE_METADATA)

    async def read_back():
        engine = make_engine(database, poolclass=NullPool)
        try:
            async with engine.connect() as conn:
                rows = await conn.execute(text("SELECT kubernetes_node FROM autoscaling_group"))
                return {bool(row[0]) for row in rows}
        finally:
            await engine.dispose()

    assert asyncio.run(read_back()) == {False}
    # without the constraint names may repeat again
    asyncio.run(_execute(database, f"UPDATE autoscaling_group SET name = 'web' WHERE id = '{_db_uuid(b)}'"))


@requires_db
@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Tokyo"])
def test_created_at_is_read_in_utc_whatever_the_time_zone_of_the_server(database, zone):
    """PostgreSQL writes now() into created_at in the time zone of the server; the API answers UTC"""
    if _backend() == "postgresql":
        name = async_url(database).database
        asyncio.run(_execute(database, f"ALTER DATABASE \"{name}\" SET timezone = '{zone}'"))
    elif zone != "UTC":
        pytest.skip("only PostgreSQL sessions have the time zone of the server")
    migrate.migrate()
    before = datetime.now(timezone.utc)
    summer = "2026-07-01 12:00:00"

    async def scenario():
        engine = make_engine(database, poolclass=NullPool)
        try:
            async with AsyncSession(engine, expire_on_commit=False) as db:
                row = ClusterConfigurationProfile(cpu_max=1, ram_max=1)
                db.add(row)
                await db.commit()
                await db.refresh(row)
                read = await db.scalar(select(ClusterConfigurationProfile.created_at))
                # ages are computed on the DB clock
                recent = select(ClusterConfigurationProfile.id).where(
                    ClusterConfigurationProfile.created_at >= db_ago(5),
                    ClusterConfigurationProfile.created_at <= db_ago(-5))
                assert (await db.scalars(recent)).all() == [row.id]
                # a row of an earlier version, in summer time
                await db.execute(text(f"UPDATE cluster_configuration_profile SET created_at = '{summer}'"))
                old = await db.scalar(select(ClusterConfigurationProfile.created_at))
                return row, read, old
        finally:
            await engine.dispose()

    row, read, old = asyncio.run(scenario())
    assert row.created_at == read and read.utcoffset() == timedelta(0)
    assert abs(read - before) < timedelta(minutes=1) and abs(row.updated_at - before) < timedelta(minutes=1)
    assert old == datetime.fromisoformat(summer).replace(tzinfo=ZoneInfo(zone))
    assert ClusterProfile.model_validate(row).model_dump(mode="json")["created_at"].endswith("Z")


def test_a_cancelled_task_leaves_no_lock_in_sqlite(tmp_path):
    async def scenario():
        engine = make_engine(f"sqlite:///{tmp_path}/lock.db", schema="", poolclass=NullPool)

        async def read():
            async with engine.connect() as conn:
                for _ in range(1000):
                    await conn.execute(text("SELECT * FROM t"))

        async def write():
            async with engine.begin() as conn:
                await conn.execute(text("INSERT INTO t VALUES (1)"))

        async with engine.begin() as conn:
            await conn.execute(text("CREATE TABLE t (a INTEGER)"))
        await write()
        for n in range(40):  # cancelled at various points, some of them in the middle of a query
            reader = asyncio.create_task(read())
            await asyncio.sleep(0.005 + n * 0.0002)
            reader.cancel()
            await asyncio.wait([reader])
            del reader
            await asyncio.wait_for(write(), timeout=5)
        await engine.dispose()

    gc.disable()  # it would take the cursor left open away, and the lock with it
    try:
        asyncio.run(scenario())
    finally:
        gc.enable()


@requires_postgres
def test_import_refuses_a_database_of_something_else(new_database, monkeypatch):
    source = new_database("postgresql")
    asyncio.run(_execute(source, "CREATE TABLE vms (id uuid PRIMARY KEY)"))
    monkeypatch.setattr(config, "DATABASE_URL", new_database("sqlite"))
    migrate.migrate()
    with pytest.raises(ImportFailed, match="ovirt-autoscaling database"):
        asyncio.run(import_database(source))
