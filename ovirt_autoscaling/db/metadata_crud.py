"""What the metadata of an instance is built from (metadata.py), and the owners of instance tokens"""
import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling.db.models import (
    AutoScalingGroup,
    Instance,
    LaunchTemplateVersion,
    LifecycleAction,
    LifecycleHook,
)


async def token_owner(db: AsyncSession, token: str) -> uuid.UUID | None:
    """The oVirt id of the instance whose instance token this is"""
    if not token:
        return None
    result = await db.execute(select(Instance.instance_id).where(Instance.instance_token == token))
    return result.scalars().first()


async def metadata_rows(db: AsyncSession, vm_id):
    """
    (instance, group, launch template version, [(open action, for_instance)]) of an instance in
    a group, or None. for_instance: the hook has no notification target (or is gone), so only
    the instance completes the action.
    """
    row = (await db.execute(
        select(Instance, AutoScalingGroup)
        .join(AutoScalingGroup, Instance.autoscaling_group_id == AutoScalingGroup.id)
        .where(Instance.instance_id == vm_id)
    )).first()
    if row is None:
        return None
    inst, group = row
    version = None
    if inst.launch_template_id is not None and inst.launch_template_version is not None:
        version = (await db.execute(select(LaunchTemplateVersion).where(
            LaunchTemplateVersion.launch_template_id == inst.launch_template_id,
            LaunchTemplateVersion.version_number == inst.launch_template_version,
        ))).scalars().first()
    actions = (await db.execute(
        select(LifecycleAction, LifecycleHook.notification_target_id)
        .outerjoin(LifecycleHook, LifecycleAction.lifecycle_hook_id == LifecycleHook.id)
        .where(LifecycleAction.instance_id == inst.instance_id, LifecycleAction.result.is_(None))
        .order_by(LifecycleAction.started_at, LifecycleAction.lifecycle_hook_name)
    )).all()
    return inst, group, version, [(action, target_id is None) for action, target_id in actions]
