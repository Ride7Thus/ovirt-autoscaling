"""
`ovirt-autoscaling-setup db import --from <url>`: copies the data of a 1.x database (PostgreSQL,
any of its revisions) into the configured database, which must be migrated and empty.

Profiles, groups, scaling rules, instances (the VMs the groups own) and cooldown timers keep
their ids. Columns 2.0 no longer has (ansible_role) are dropped; columns the source does not
have yet get their defaults. Everything is written in one transaction.
"""
from sqlalchemy import MetaData, func, insert, inspect, select
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import NullPool

from ovirt_autoscaling.db.database import make_engine
from ovirt_autoscaling.db.models import Base

# parents first
TABLES = ("cluster_configuration_profile", "autoscaling_group", "scaling_rule", "instance", "autoscaling_timer")


class ImportFailed(Exception):
    """The import cannot be done; nothing was written"""


async def _read_source(source: AsyncEngine) -> tuple[dict[str, list[dict]], dict[str, set[str]]]:
    """Rows of the known tables, and the columns that were dropped on the way"""
    metadata = MetaData()
    async with source.connect() as conn:
        present = await conn.run_sync(lambda sync: set(inspect(sync).get_table_names()))
        missing = [t for t in ("autoscaling_group", "instance") if t not in present]
        if missing:
            raise ImportFailed(f"The source has no {', '.join(missing)} table: is it an ovirt-autoscaling database?")
        await conn.run_sync(lambda sync: metadata.reflect(sync, only=[t for t in TABLES if t in present]))
        rows, dropped = {}, {}
        for name in TABLES:
            table = metadata.tables.get(name)
            if table is None:
                rows[name] = []
                continue
            known = set(Base.metadata.tables[name].columns.keys())
            dropped[name] = set(table.columns.keys()) - known
            result = await conn.execute(select(*[c for c in table.columns if c.name in known]))
            rows[name] = [dict(row._mapping) for row in result]
    return rows, dropped


async def _check_empty(target: AsyncEngine) -> None:
    async with target.connect() as conn:
        for name in TABLES:
            count = (await conn.execute(select(func.count()).select_from(Base.metadata.tables[name]))).scalar_one()
            if count:
                raise ImportFailed(f"The target database is not empty ({name}: {count} rows): import into a new one")


async def import_database(source_url: str, target: AsyncEngine | None = None, dry_run: bool = False) -> dict:
    """
    Copy the rows; returns {"rows": {table: count}, "dropped": {table: [columns]}}.
    With dry_run nothing is written.
    """
    source = make_engine(source_url, schema="", poolclass=NullPool)
    own_target = target is None
    target = target or make_engine(poolclass=NullPool)
    try:
        rows, dropped = await _read_source(source)
        await _check_empty(target)
        if not dry_run:
            async with target.begin() as conn:
                for name in TABLES:
                    if rows[name]:
                        await conn.execute(insert(Base.metadata.tables[name]), rows[name])
        return {
            "rows": {name: len(rows[name]) for name in TABLES},
            "dropped": {name: sorted(columns) for name, columns in dropped.items() if columns},
        }
    finally:
        await source.dispose()
        if own_target:
            await target.dispose()
