import uuid
from datetime import datetime, timezone

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload

from ovirt_autoscaling.db.models import (
    AutoScalingGroup,
    AutoScalingTimer,
    ClusterConfigurationProfile,
    ControllerLease,
    Instance,
    LaunchTemplate,
    LaunchTemplateVersion,
    ScalingRule,
)
from ovirt_autoscaling.db.schemas import (
    DEFAULT_VERSION,
    LATEST_VERSION,
    AutoScalingGroupCreate,
    AutoScalingGroupUpdate,
    AutoScalingTimerUpdate,
    ClusterConfigurationProfileCreate,
    ClusterConfigurationProfileUpdate,
    InstanceCreate,
    InstanceUpdate,
    LaunchTemplateData,
    ScalingRuleCreate,
    ScalingRuleUpdate,
)
from ovirt_autoscaling.db.types import db_ago, db_now, db_now_plus

# Input dicts are passed through the pydantic schemas: they coerce types (str -> UUID, ...)
# and whitelist the fields that may be written.


async def upsert(db: AsyncSession, model, key: dict, values: dict, insert_only: dict | None = None) -> None:
    """
    Atomic INSERT of key + values + insert_only, or UPDATE of `values` when the row with primary
    key `key` exists (nothing is updated when `values` is empty). Safe when two sessions write
    the same row.
    """
    backend = db.bind.dialect.name
    row = {**key, **(insert_only or {}), **values}
    if backend in ("mysql", "mariadb"):
        stmt = mysql.insert(model).values(**row)
        # MySQL has no "do nothing": assigning the key to itself changes nothing
        changes = values or {name: stmt.inserted[name] for name in key}
        await db.execute(stmt.on_duplicate_key_update(**changes))
        return
    insert = {"postgresql": postgresql.insert, "sqlite": sqlite.insert}.get(backend)
    if insert is None:
        raise NotImplementedError(f"upsert on {backend}")
    stmt = insert(model).values(**row)
    index = [getattr(model, name) for name in key]
    if values:
        stmt = stmt.on_conflict_do_update(index_elements=index, set_=values)
    else:
        stmt = stmt.on_conflict_do_nothing(index_elements=index)
    await db.execute(stmt)


# ----------------------------
# ScalingRule CRUD
# ----------------------------
async def create_scaling_rule(db: AsyncSession, rule_input: dict):
    rule = ScalingRuleCreate(**rule_input)
    db_rule = ScalingRule(**rule.model_dump())
    db.add(db_rule)
    await db.commit()
    await db.refresh(db_rule)
    return db_rule

async def get_scaling_rule(db: AsyncSession, rule_id):
    result = await db.execute(select(ScalingRule).where(ScalingRule.id == rule_id))
    return result.scalars().first()

async def update_scaling_rule(db: AsyncSession, rule_id, rule_update_input: dict):
    rule_update = ScalingRuleUpdate(**rule_update_input)
    db_rule = await get_scaling_rule(db, rule_id)
    if not db_rule:
        return None
    for key, value in rule_update.model_dump(exclude_unset=True).items():
        setattr(db_rule, key, value)
    await db.commit()
    await db.refresh(db_rule)
    return db_rule

async def delete_scaling_rule(db: AsyncSession, rule_id):
    db_rule = await get_scaling_rule(db, rule_id)
    if not db_rule:
        return None
    await db.delete(db_rule)
    await db.commit()
    return db_rule

async def get_scaling_rules_by_autoscaling_group(db: AsyncSession, group_id):
    result = await db.execute(
        select(ScalingRule)
        .where(ScalingRule.autoscaling_group_id == group_id)
        .order_by(ScalingRule.created_at, ScalingRule.id)
    )
    return result.scalars().all()

# ----------------------------
# AutoScalingGroup CRUD
# ----------------------------
async def create_autoscaling_group(db: AsyncSession, group_input: dict):
    group = AutoScalingGroupCreate(**group_input)
    db_group = AutoScalingGroup(**group.model_dump())
    db.add(db_group)
    await db.commit()
    await db.refresh(db_group)
    return db_group

async def get_autoscaling_group(db: AsyncSession, group_id, with_instances: bool = False):
    query = select(AutoScalingGroup).where(AutoScalingGroup.id == group_id)
    if with_instances:
        # One statement (consistent desired_capacity and instance states), always re-read from the DB
        query = query.options(joinedload(AutoScalingGroup.instances)).execution_options(populate_existing=True)
    result = await db.execute(query)
    return result.unique().scalars().first()

async def list_autoscaling_groups(db: AsyncSession):
    result = await db.execute(select(AutoScalingGroup).order_by(AutoScalingGroup.name))
    return result.scalars().all()

async def update_autoscaling_group(db: AsyncSession, group_id, group_update_input: dict):
    group_update = AutoScalingGroupUpdate(**group_update_input)
    db_group = await get_autoscaling_group(db, group_id)
    if not db_group:
        return None
    for key, value in group_update.model_dump(exclude_unset=True).items():
        setattr(db_group, key, value)
    await db.commit()
    await db.refresh(db_group)
    return db_group

async def mark_autoscaling_group_for_deletion(db: AsyncSession, group_id):
    group = await get_autoscaling_group(db, group_id)
    if not group:
        return None
    group.marked_for_deletion = True
    await db.commit()
    await db.refresh(group)
    return group

async def finalize_autoscaling_group_deletion(db: AsyncSession, group_id):
    cnt = (
        await db.execute(
            select(func.count())
            .select_from(Instance)
            .where(Instance.autoscaling_group_id == group_id)
        )
    ).scalar_one()
    if cnt > 0:
        raise RuntimeError(f"Group {group_id} still has {cnt} instances")

    await db.execute(
        delete(ScalingRule)
        .where(ScalingRule.autoscaling_group_id == group_id)
    )

    result = await db.execute(
        delete(AutoScalingGroup)
        .where(AutoScalingGroup.id == group_id)
    )
    if result.rowcount == 0:
        await db.rollback()
        return None

    await db.commit()
    return {"deleted_group_id": str(group_id)}

# ----------------------------
# Instance CRUD
#
# Note: `instance_id` is the oVirt VM UUID, `id` is the DB primary key.
# The get/update/delete helpers below look instances up by the oVirt UUID.
# ----------------------------
async def create_instance(db: AsyncSession, instance_input: dict, id: uuid.UUID | None = None):
    instance = InstanceCreate(**instance_input)
    db_instance = Instance(**instance.model_dump())
    if id is not None:
        db_instance.id = id
    db.add(db_instance)
    await db.commit()
    await db.refresh(db_instance)
    return db_instance

async def get_instance(db: AsyncSession, instance_id):
    result = await db.execute(select(Instance).where(Instance.instance_id == instance_id))
    return result.scalars().first()

async def list_instances(db: AsyncSession):
    result = await db.execute(select(Instance).order_by(Instance.created_at))
    return result.scalars().all()

async def update_instance(db: AsyncSession, instance_id, instance_update_input: dict):
    instance_update = InstanceUpdate(**instance_update_input)
    db_instance = await get_instance(db, instance_id)
    if not db_instance:
        return None
    for key, value in instance_update.model_dump(exclude_unset=True).items():
        setattr(db_instance, key, value)
    await db.commit()
    await db.refresh(db_instance)
    return db_instance

async def delete_instance(db: AsyncSession, instance_id):
    db_instance = await get_instance(db, instance_id)
    if not db_instance:
        return None
    await db.delete(db_instance)
    await db.commit()
    return db_instance

class Conflict(Exception):
    """The requested change is not possible in the current state"""


async def _update_instance_if(db: AsyncSession, instance_id, condition, **values) -> bool:
    """Atomic conditional update; True if the row was updated"""
    result = await db.execute(
        update(Instance)
        .where(Instance.instance_id == instance_id, condition)
        .values(**values)
        .execution_options(synchronize_session="fetch")
    )
    await db.commit()
    return result.rowcount > 0

async def set_instance_status(db: AsyncSession, instance_id, status: str) -> bool:
    """
    Status change that never overrides 'failed'/'terminating' (e.g. an instance
    deleted via API while it was starting)
    """
    return await _update_instance_if(db, instance_id, Instance.status.notin_(["failed", "terminating"]), status=status)

async def mark_instance_draining(db: AsyncSession, instance_id) -> bool:
    """Drain started by the controller: only while the instance is serving"""
    return await _update_instance_if(
        db, instance_id, Instance.status.notin_(["failed", "terminating"]),
        status="terminating", termination_requested=None
    )

async def cancel_instance_drain(db: AsyncSession, instance_id) -> bool:
    """Return a drained instance to service, unless its removal was requested via API"""
    return await _update_instance_if(
        db, instance_id, (Instance.status == "terminating") & Instance.termination_requested.is_(None),
        status="up"
    )

async def request_instance_termination(db: AsyncSession, instance_id, mode: str, decrement_desired_capacity: bool):
    """
    Removal requested via API ('drain': once idle, 'immediate'): marks the instance and,
    optionally, lowers desired_capacity of its group in one transaction.
    Returns the instance (None if it does not exist); raises Conflict if it cannot be done.
    Nothing is written in these two cases. A repeated request does not lower desired_capacity
    again; 'immediate' wins over 'drain'.
    """
    inst = (await db.execute(
        select(Instance)
        .where(Instance.instance_id == instance_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()
    if inst is None:
        return None

    if inst.autoscaling_group_id is None and (mode == "drain" or decrement_desired_capacity):
        raise Conflict("The instance is not in an autoscaling group: it can only be deleted right away")

    if decrement_desired_capacity and inst.status not in ("failed", "terminating"):
        result = await db.execute(
            update(AutoScalingGroup)
            .where(
                AutoScalingGroup.id == inst.autoscaling_group_id,
                AutoScalingGroup.desired_capacity > AutoScalingGroup.min_size
            )
            .values(desired_capacity=AutoScalingGroup.desired_capacity - 1)
            .execution_options(synchronize_session="fetch")
        )
        if result.rowcount == 0:
            raise Conflict("The group is at min_size: lower min_size to scale it down")

    inst.status = "terminating"
    if inst.termination_requested != "immediate":
        inst.termination_requested = mode
    await db.commit()
    await db.refresh(inst)
    return inst

async def set_desired_capacity(db: AsyncSession, group_id, desired: int, honor_cooldown: bool = False):
    """
    Like AWS SetDesiredCapacity: the controller then creates or drains instances. Returns the
    group (None if it does not exist). Raises ValueError outside [min_size, max_size] and
    Conflict for a group being deleted or, with honor_cooldown, one in its cooldown in the
    direction of the change (the timer the scaling rules set). Nothing is written then.
    """
    group = (await db.execute(
        select(AutoScalingGroup)
        .where(AutoScalingGroup.id == group_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()
    if group is None:
        return None
    if group.marked_for_deletion:
        raise Conflict("The group is being deleted")
    if not group.min_size <= desired <= group.max_size:
        raise ValueError(
            f"desired_capacity {desired} is outside [min_size {group.min_size}, max_size {group.max_size}]"
        )

    if honor_cooldown and desired != group.desired_capacity:
        timer = (await db.execute(
            select(AutoScalingTimer)
            .where(AutoScalingTimer.group_id == group.id)
            .execution_options(populate_existing=True)
        )).scalars().first()
        until = None
        if timer is not None:
            until = timer.not_before_down if desired < group.desired_capacity else timer.not_before_up
        if until is not None and until > datetime.now(timezone.utc):
            raise Conflict(f"The group is in its scaling cooldown until {until.isoformat()}")

    group.desired_capacity = desired
    await db.commit()
    await db.refresh(group)
    return group

async def get_immediate_terminations(db: AsyncSession):
    """Instances whose immediate removal was requested via API"""
    result = await db.execute(
        select(Instance).where(
            Instance.termination_requested == "immediate",
            Instance.status.in_(["terminating", "failed"])
        )
    )
    return result.scalars().all()

async def get_instances_by_group(db: AsyncSession, group_id):
    """All instances of a group, whatever their status (always re-read from the DB)"""
    result = await db.execute(
        select(Instance)
        .where(Instance.autoscaling_group_id == group_id)
        .order_by(Instance.created_at)
        .execution_options(populate_existing=True)
    )
    return result.scalars().all()

async def get_provisioned_instances_by_group(db: AsyncSession, group_id):
    """Get only provisioned instances for a group"""
    result = await db.execute(
        select(Instance).where(
            Instance.autoscaling_group_id == group_id,
            Instance.provisioned.is_(True)
        )
    )
    return result.scalars().all()

async def count_instances_created_since(db: AsyncSession, group_id, minutes: int) -> int:
    """Rows created in the last N minutes. Compared on the DB clock, so naive timestamps are safe."""
    result = await db.execute(
        select(func.count())
        .select_from(Instance)
        .where(
            Instance.autoscaling_group_id == group_id,
            Instance.created_at >= db_ago(minutes)
        )
    )
    return result.scalar_one()

async def get_unprovisioned_instances(db: AsyncSession):
    """Instances still being created/provisioned (used to resume work after a restart)"""
    result = await db.execute(
        select(Instance).where(
            Instance.provisioned.is_(False),
            Instance.status.notin_(["failed", "terminating"])
        )
    )
    return result.scalars().all()

async def get_stuck_instances(db: AsyncSession, failed_minutes: int, unprovisioned_minutes: int):
    """
    Failed instances older than `failed_minutes` and instances that are still
    unprovisioned after `unprovisioned_minutes`. Ages are computed on the DB clock.
    """
    result = await db.execute(
        select(Instance).where(
            (
                (Instance.status == "failed")
                & (Instance.created_at <= db_ago(failed_minutes))
            ) | (
                (Instance.provisioned.is_(False))
                & (Instance.status.notin_(["failed", "terminating"]))
                & (Instance.created_at <= db_ago(unprovisioned_minutes))
            )
        )
    )
    return result.scalars().all()

# ----------------------------
# ClusterConfigurationProfile CRUD
# ----------------------------
async def create_cluster_configuration_profile(db: AsyncSession, profile_input: dict):
    profile = ClusterConfigurationProfileCreate(**profile_input)
    db_profile = ClusterConfigurationProfile(**profile.model_dump())
    db.add(db_profile)
    await db.commit()
    await db.refresh(db_profile)
    return db_profile

async def get_cluster_configuration_profile(db: AsyncSession, profile_id):
    result = await db.execute(select(ClusterConfigurationProfile).where(ClusterConfigurationProfile.id == profile_id))
    return result.scalars().first()

async def update_cluster_configuration_profile(db: AsyncSession, profile_id, profile_update_input: dict):
    profile_update = ClusterConfigurationProfileUpdate(**profile_update_input)
    db_profile = await get_cluster_configuration_profile(db, profile_id)
    if not db_profile:
        return None
    for key, value in profile_update.model_dump(exclude_unset=True).items():
        setattr(db_profile, key, value)
    await db.commit()
    await db.refresh(db_profile)
    return db_profile

async def delete_cluster_configuration_profile(db: AsyncSession, profile_id):
    db_profile = await get_cluster_configuration_profile(db, profile_id)
    if not db_profile:
        return None
    groups = (await db.execute(
        select(AutoScalingGroup.name, AutoScalingGroup.marked_for_deletion)
        .where(AutoScalingGroup.cluster_configuration_profile_id == profile_id)
        .order_by(AutoScalingGroup.name)
    )).all()
    if groups:
        names = ", ".join(f"{name} (being deleted)" if deleting else name for name, deleting in groups)
        raise Conflict(f"The profile is used by autoscaling group(s): {names}")
    await db.delete(db_profile)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict("The profile is used by an autoscaling group")
    return db_profile

# ----------------------------
# Launch templates
# ----------------------------
def version_row(data: dict, init_kind: str | None) -> dict:
    """Column values of a version from its data (validated by LaunchTemplateData)"""
    version = LaunchTemplateData(**data)
    row = version.model_dump(mode="json")
    # unset initialization fields stay the template's: keep only those that were given
    row["initialization"] = (
        version.initialization.model_dump(mode="json", exclude_none=True) if version.initialization else None
    )
    row["init_kind"] = init_kind
    return row


def version_data(version: LaunchTemplateVersion) -> dict:
    """The data of a stored version, as LaunchTemplateData takes it"""
    return {name: getattr(version, name) for name in LaunchTemplateData.model_fields}


async def list_launch_templates(db: AsyncSession):
    result = await db.execute(select(LaunchTemplate).order_by(LaunchTemplate.name))
    return result.scalars().all()


async def get_launch_template(db: AsyncSession, template_id, for_update: bool = False):
    query = select(LaunchTemplate).where(LaunchTemplate.id == template_id).execution_options(populate_existing=True)
    if for_update:
        query = query.with_for_update()
    return (await db.execute(query)).scalars().first()


async def _check_name_free(db: AsyncSession, name: str, own_id=None) -> None:
    query = select(LaunchTemplate.id).where(LaunchTemplate.name == name)
    if own_id is not None:
        query = query.where(LaunchTemplate.id != own_id)
    if (await db.execute(query)).first():
        raise Conflict(f"A launch template named {name} exists")


async def _commit_named(db: AsyncSession, name: str) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict(f"A launch template named {name} exists")


async def create_launch_template(db: AsyncSession, name: str, description: str | None, data: dict,
                                 init_kind: str | None):
    """A launch template with its first version; Conflict when the name is taken"""
    await _check_name_free(db, name)
    template = LaunchTemplate(id=uuid.uuid4(), name=name, description=description, default_version=1, latest_version=1)
    db.add(template)
    db.add(LaunchTemplateVersion(launch_template_id=template.id, version_number=1, **version_row(data, init_kind)))
    await _commit_named(db, name)
    await db.refresh(template)
    return template


async def update_launch_template(db: AsyncSession, template_id, changes: dict):
    """name, description, default_version. ValueError for a version that does not exist"""
    template = await get_launch_template(db, template_id, for_update=True)
    if template is None:
        return None
    if changes.get("default_version") is not None:
        if await get_launch_template_version(db, template_id, changes["default_version"]) is None:
            await db.rollback()
            raise ValueError(f"Version {changes['default_version']} does not exist")
    if changes.get("name") is not None:
        await _check_name_free(db, changes["name"], own_id=template.id)
    for key in ("name", "description", "default_version"):
        if key in changes and (changes[key] is not None or key == "description"):
            setattr(template, key, changes[key])
    await _commit_named(db, template.name)
    await db.refresh(template)
    return template


async def groups_using_launch_template(db: AsyncSession, template_id):
    result = await db.execute(
        select(AutoScalingGroup)
        .where(AutoScalingGroup.launch_template_id == template_id)
        .order_by(AutoScalingGroup.name)
    )
    return result.scalars().all()


def _group_names(groups) -> str:
    return ", ".join(f"{g.name} (being deleted)" if g.marked_for_deletion else g.name for g in groups)


async def delete_launch_template(db: AsyncSession, template_id):
    template = await get_launch_template(db, template_id)
    if template is None:
        return None
    groups = await groups_using_launch_template(db, template_id)
    if groups:
        raise Conflict(f"The launch template is used by autoscaling group(s): {_group_names(groups)}")
    await db.delete(template)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict("The launch template is used by an autoscaling group")
    return template


async def list_launch_template_versions(db: AsyncSession, template_id):
    result = await db.execute(
        select(LaunchTemplateVersion)
        .where(LaunchTemplateVersion.launch_template_id == template_id)
        .order_by(LaunchTemplateVersion.version_number.desc())
    )
    return result.scalars().all()


async def get_launch_template_version(db: AsyncSession, template_id, number: int):
    result = await db.execute(
        select(LaunchTemplateVersion).where(
            LaunchTemplateVersion.launch_template_id == template_id,
            LaunchTemplateVersion.version_number == number,
        )
    )
    return result.scalars().first()


def version_number(template: LaunchTemplate, ref: str) -> int:
    """The number a version reference ('$Default', '$Latest' or a number) stands for"""
    if ref == DEFAULT_VERSION:
        return template.default_version
    if ref == LATEST_VERSION:
        return template.latest_version
    return int(ref)


async def resolve_launch_template_version(db: AsyncSession, template_id, ref: str):
    """The version a group launches; None when the template or the version does not exist"""
    template = await get_launch_template(db, template_id)
    if template is None:
        return None
    return await get_launch_template_version(db, template_id, version_number(template, ref))


async def create_launch_template_version(db: AsyncSession, template_id, data: dict, init_kind: str | None):
    """The next version (latest_version + 1), which becomes $Latest"""
    template = await get_launch_template(db, template_id, for_update=True)
    if template is None:
        return None
    number = template.latest_version + 1
    version = LaunchTemplateVersion(launch_template_id=template.id, version_number=number,
                                    **version_row(data, init_kind))
    db.add(version)
    template.latest_version = number
    await db.commit()
    await db.refresh(version)
    return version


async def delete_launch_template_version(db: AsyncSession, template_id, number: int):
    """
    Conflict for the default and the latest version, a version a group launches by its number
    and one instances were created with (their records keep it)
    """
    template = await get_launch_template(db, template_id, for_update=True)
    version = await get_launch_template_version(db, template_id, number) if template else None
    if version is None:
        await db.rollback()
        return None
    reason = None
    if number == template.default_version:
        reason = "The default version cannot be deleted: make another version the default first"
    elif number == template.latest_version:
        reason = "The latest version cannot be deleted"
    else:
        groups = [g for g in await groups_using_launch_template(db, template_id)
                  if g.launch_template_version == str(number)]
        if groups:
            reason = f"Version {number} is launched by autoscaling group(s): {_group_names(groups)}"
        elif (await db.execute(
            select(func.count()).select_from(Instance).where(
                Instance.launch_template_id == template_id, Instance.launch_template_version == number)
        )).scalar_one():
            reason = f"Instances were created with version {number}"
    if reason:
        await db.rollback()
        raise Conflict(reason)
    await db.delete(version)
    await db.commit()
    return version


# ----------------------------
# AutoScalingTimer CRUD
# ----------------------------
async def get_autoscaling_timer(db: AsyncSession, group_id):
    result = await db.execute(
        select(AutoScalingTimer)
        .where(AutoScalingTimer.group_id == group_id)
        .execution_options(populate_existing=True)
    )
    return result.scalars().first()


async def create_or_update_autoscaling_timer(db: AsyncSession, group_id, timer_input: dict):
    """Atomic upsert: safe when two sessions write the timer of the same group"""
    values = AutoScalingTimerUpdate(**timer_input).model_dump(exclude_unset=True)
    if values:
        values["updated_at"] = db_now()
    await upsert(db, AutoScalingTimer, {"group_id": uuid.UUID(str(group_id))}, values)
    await db.commit()
    return await get_autoscaling_timer(db, group_id)


# ----------------------------
# Leader lease
# ----------------------------
async def acquire_lease(db: AsyncSession, name: str, holder: str, ttl_seconds: int) -> bool:
    """
    Take or renew the lease `name` for `holder` until DB now + ttl. True when `holder` holds it:
    it held it already, or it was free or expired.
    """
    # the row exists from now on (free, already expired)
    await upsert(db, ControllerLease, {"name": name}, {}, insert_only={"holder": None, "expires_at": db_ago(0)})
    result = await db.execute(
        update(ControllerLease)
        .where(
            ControllerLease.name == name,
            (ControllerLease.holder == holder)
            | ControllerLease.holder.is_(None)
            | (ControllerLease.expires_at < db_ago(0))
        )
        .values(holder=holder, expires_at=db_now_plus(ttl_seconds))
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return result.rowcount > 0


async def release_lease(db: AsyncSession, name: str, holder: str) -> None:
    await db.execute(
        update(ControllerLease)
        .where(ControllerLease.name == name, ControllerLease.holder == holder)
        .values(holder=None, expires_at=db_ago(0))
        .execution_options(synchronize_session=False)
    )
    await db.commit()


async def get_lease(db: AsyncSession, name: str):
    result = await db.execute(
        select(ControllerLease).where(ControllerLease.name == name).execution_options(populate_existing=True)
    )
    return result.scalars().first()
