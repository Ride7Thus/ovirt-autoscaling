"""
`ovirt-autoscaling-setup db import --from <url>`: copies the data of a 1.x database (PostgreSQL,
any of its revisions) into the configured database, which must be migrated and empty.

Profiles, groups, scaling rules, instances (the VMs the groups own) and cooldown timers keep
their ids. Every group gets a launch template of its own whose version 1 launches what the
group launched (template_id, vm_cpu, vm_ram); its instances are recorded as launched from it.
Columns 2.x no longer has (ansible_role, kubernetes_node) are dropped; columns the source does
not have yet get their defaults. Scaling rules on Kubernetes requests (cpu_requests,
ram_requests) are skipped. Groups that share a name are renamed like the migration of 2.1 does
(db/group_names.py). Everything is written in one transaction.
"""
from datetime import datetime, timezone

from sqlalchemy import MetaData, func, insert, inspect, select
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import NullPool

from ovirt_autoscaling.db.database import make_engine
from ovirt_autoscaling.db.group_names import unique_name
from ovirt_autoscaling.db.launch_v1 import launch_templates_for
from ovirt_autoscaling.db.models import Base
from ovirt_autoscaling.lifecycle import initial_state

# parents first
TABLES = ("cluster_configuration_profile", "autoscaling_group", "scaling_rule", "instance", "autoscaling_timer")
LAUNCH_TABLES = ("launch_template", "launch_template_version")
# 1.x group columns that become version 1 of the group's launch template
LAUNCH_COLUMNS = {"template_id", "vm_cpu", "vm_ram"}
# 1.x metrics of Kubernetes requests: the service no longer reads them
REQUEST_METRICS = {"cpu_requests", "ram_requests"}
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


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
            if name == "autoscaling_group":
                known |= LAUNCH_COLUMNS
            dropped[name] = set(table.columns.keys()) - known
            result = await conn.execute(select(*[c for c in table.columns if c.name in known]))
            rows[name] = [dict(row._mapping) for row in result]
    return rows, dropped


def _add_launch_templates(rows: dict[str, list[dict]]) -> None:
    """Version 1 of a launch template for every group, in place of its template_id / vm_cpu / vm_ram"""
    templates, versions, by_group = launch_templates_for(rows["autoscaling_group"])
    rows["launch_template"], rows["launch_template_version"] = templates, versions
    for group in rows["autoscaling_group"]:
        for column in LAUNCH_COLUMNS:
            group.pop(column, None)
        group["launch_template_id"] = by_group[group["id"]]
        group["launch_template_version"] = "$Default"
    for instance in rows["instance"]:
        template = by_group.get(instance["autoscaling_group_id"])
        instance["launch_template_id"] = template
        instance["launch_template_version"] = 1 if template else None
        instance["lifecycle_state"] = initial_state(instance.get("status"), bool(instance.get("provisioned")))


def _skip_request_rules(rows: dict[str, list[dict]]) -> list[dict]:
    """The rules on Kubernetes requests are not imported: {id, group, metric} of each"""
    names = {group["id"]: group["name"] for group in rows["autoscaling_group"]}
    skipped = [{"id": str(rule["id"]), "group": names.get(rule.get("autoscaling_group_id")),
                "metric": rule["metric_name"]}
               for rule in rows["scaling_rule"] if rule.get("metric_name") in REQUEST_METRICS]
    rows["scaling_rule"] = [rule for rule in rows["scaling_rule"] if rule.get("metric_name") not in REQUEST_METRICS]
    return skipped


def _oldest_first(group: dict):
    created = group.get("created_at")
    if created is not None and created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return created or EPOCH, str(group["id"])


async def _insert_groups(conn, groups: list[dict]) -> list[dict]:
    """
    One by one, oldest first: a name another group has (as the target database compares
    names) gets the start of the group id appended. Returns {id, from, to} of each renamed group.
    """
    table = Base.metadata.tables["autoscaling_group"]
    renamed, kept = [], []
    for group in sorted(groups, key=_oldest_first):
        name = await conn.run_sync(lambda sync, g=group: unique_name(sync, g["name"], g["id"], among=kept))
        if name != group["name"]:
            renamed.append({"id": str(group["id"]), "from": group["name"], "to": name})
        await conn.execute(insert(table), [{**group, "name": name}])
        kept.append(group["id"])
    return renamed


async def _check_empty(target: AsyncEngine) -> None:
    async with target.connect() as conn:
        for name in LAUNCH_TABLES + TABLES:
            count = (await conn.execute(select(func.count()).select_from(Base.metadata.tables[name]))).scalar_one()
            if count:
                raise ImportFailed(f"The target database is not empty ({name}: {count} rows): import into a new one")


async def import_database(source_url: str, target: AsyncEngine | None = None, dry_run: bool = False) -> dict:
    """
    Copy the rows; returns {"rows": {table: count}, "dropped": {table: [columns]},
    "skipped_rules": [{id, group, metric}], "renamed_groups": [{id, from, to}]}.
    With dry_run nothing is written (and renamed_groups stays empty: the names are compared by
    the target database while the groups are written).
    """
    source = make_engine(source_url, schema="", poolclass=NullPool)
    own_target = target is None
    target = target or make_engine(poolclass=NullPool)
    renamed = []
    try:
        rows, dropped = await _read_source(source)
        _add_launch_templates(rows)
        skipped = _skip_request_rules(rows)
        await _check_empty(target)
        if not dry_run:
            async with target.begin() as conn:
                for name in LAUNCH_TABLES + TABLES:
                    if name == "autoscaling_group":
                        renamed = await _insert_groups(conn, rows[name])
                    elif rows[name]:
                        await conn.execute(insert(Base.metadata.tables[name]), rows[name])
        return {
            "rows": {name: len(rows[name]) for name in LAUNCH_TABLES + TABLES},
            "dropped": {name: sorted(columns) for name, columns in dropped.items() if columns},
            "skipped_rules": skipped,
            "renamed_groups": renamed,
        }
    finally:
        await source.dispose()
        if own_target:
            await target.dispose()
