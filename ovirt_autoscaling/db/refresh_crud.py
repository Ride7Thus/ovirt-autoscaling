"""
Instance refreshes (instance_refresh) and the rebalance recommendation of instances: what the
API starts, cancels and rolls back, and the transitions the controller makes.

A refresh with a desired configuration sets it on the group when it is created, so every
instance launched from then on (replacements, scale out) gets it; the configuration of the
group before it is kept, and a rollback puts it back. The instances to replace are chosen by
the controller when the refresh (or its rollback) starts: instance_ids is null until then.
"""
import uuid
from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.db.crud import Conflict, get_launch_template, version_number
from ovirt_autoscaling.db.models import AutoScalingGroup, Instance, InstanceRefresh


async def get_refresh(db: AsyncSession, refresh_id) -> InstanceRefresh | None:
    return (await db.execute(select(InstanceRefresh).where(InstanceRefresh.id == refresh_id))).scalars().first()


async def list_refreshes(db: AsyncSession, group_id, limit: int = 50) -> list[InstanceRefresh]:
    """The refreshes of a group, the newest first (created in the same second: the one not ended first)"""
    return list((await db.execute(
        select(InstanceRefresh).where(InstanceRefresh.autoscaling_group_id == group_id)
        .order_by(InstanceRefresh.created_at.desc(), InstanceRefresh.end_time.is_(None).desc(),
                  InstanceRefresh.end_time.desc(), InstanceRefresh.id).limit(limit)
    )).scalars().all())


async def active_refresh(db: AsyncSession, group_id, for_update: bool = False) -> InstanceRefresh | None:
    query = select(InstanceRefresh).where(InstanceRefresh.autoscaling_group_id == group_id,
                                          InstanceRefresh.status.in_(lifecycle.REFRESH_ACTIVE))
    if for_update:
        query = query.with_for_update().execution_options(populate_existing=True)
    return (await db.execute(query)).scalars().first()


async def _locked_refresh(db: AsyncSession, refresh_id) -> InstanceRefresh | None:
    return (await db.execute(
        select(InstanceRefresh).where(InstanceRefresh.id == refresh_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()


async def _locked_group(db: AsyncSession, group_id) -> AutoScalingGroup | None:
    return (await db.execute(
        select(AutoScalingGroup).where(AutoScalingGroup.id == group_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()


async def start_refresh(db: AsyncSession, group_id, desired: dict | None, preferences: dict) -> InstanceRefresh:
    """
    A new refresh (Pending) of the group; the desired configuration, when given, is set on the
    group. 409 while the group is being deleted or has a refresh that has not ended.
    """
    group = await _locked_group(db, group_id)
    if group is None:
        raise LookupError("Group")
    if group.marked_for_deletion:
        await db.rollback()
        raise Conflict("The group is being deleted")
    if await active_refresh(db, group_id) is not None:
        await db.rollback()
        raise Conflict("The group has an instance refresh that has not ended: cancel it first")
    row = InstanceRefresh(id=uuid.uuid4(), autoscaling_group_id=group.id, status=lifecycle.REFRESH_PENDING,
                          instances_to_update=0, percentage_complete=0, last_checkpoint=0, **preferences)
    if desired is not None:
        row.desired_launch_template_id = desired["launch_template_id"]
        row.desired_launch_template_version = desired["launch_template_version"]
        row.previous_launch_template_id = group.launch_template_id
        row.previous_launch_template_version = group.launch_template_version
        group.launch_template_id = desired["launch_template_id"]
        group.launch_template_version = desired["launch_template_version"]
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def resolve_target(db: AsyncSession, group) -> tuple[uuid.UUID, int] | None:
    """The launch template version the group launches now: what its instances are replaced with"""
    template = await get_launch_template(db, group.launch_template_id)
    if template is None:
        return None
    return template.id, version_number(template, group.launch_template_version)


async def choose_instances(db: AsyncSession, refresh_id, target: tuple[uuid.UUID, int], vm_ids: list[str],
                           now: datetime) -> InstanceRefresh | None:
    """
    The refresh (or its rollback) starts: the VMs to replace are chosen and get their rebalance
    recommendation. Pending -> InProgress.
    """
    row = await _locked_refresh(db, refresh_id)
    if row is None or row.status not in (lifecycle.REFRESH_PENDING, lifecycle.REFRESH_IN_PROGRESS,
                                         lifecycle.REFRESH_ROLLBACK_IN_PROGRESS) or row.instance_ids is not None:
        await db.rollback()
        return None
    if row.status == lifecycle.REFRESH_PENDING:
        row.status = lifecycle.REFRESH_IN_PROGRESS
    row.start_time = row.start_time or now
    row.target_launch_template_id, row.target_launch_template_version = target
    row.instance_ids = list(vm_ids)
    row.instances_to_update = len(vm_ids)
    row.percentage_complete = 100 if not vm_ids else 0
    if vm_ids:
        await db.execute(
            update(Instance).where(Instance.instance_id.in_([uuid.UUID(v) for v in vm_ids]),
                                   Instance.rebalance_recommended_at.is_(None))
            .values(rebalance_recommended_at=now).execution_options(synchronize_session=False)
        )
    await db.commit()
    await db.refresh(row)
    return row


async def record_progress(db: AsyncSession, refresh_id, remaining: int, percentage: int,
                          reason: str | None) -> None:
    await db.execute(
        update(InstanceRefresh).where(InstanceRefresh.id == refresh_id,
                                      InstanceRefresh.status.in_(lifecycle.REFRESH_ACTIVE))
        .values(instances_to_update=remaining, percentage_complete=percentage, status_reason=reason,
                checkpoint_until=None)
        .execution_options(synchronize_session=False)
    )
    await db.commit()


async def wait_at_checkpoint(db: AsyncSession, refresh_id, checkpoint: int, until: datetime, reason: str) -> None:
    await db.execute(
        update(InstanceRefresh).where(InstanceRefresh.id == refresh_id)
        .values(last_checkpoint=checkpoint, checkpoint_until=until, status_reason=reason)
        .execution_options(synchronize_session=False)
    )
    await db.commit()


async def _clear_rebalance(db: AsyncSession, vm_ids) -> None:
    ids = [uuid.UUID(str(v)) for v in vm_ids or ()]
    if ids:
        await db.execute(
            update(Instance).where(Instance.instance_id.in_(ids)).values(rebalance_recommended_at=None)
            .execution_options(synchronize_session=False)
        )


def _end(row: InstanceRefresh, status: str, reason: str | None, now: datetime) -> None:
    row.status, row.status_reason, row.end_time, row.checkpoint_until = status, reason, now, None


async def finish_refresh(db: AsyncSession, refresh_id, status: str, reason: str | None, now: datetime) -> bool:
    """
    The refresh has ended (Successful, Cancelled, RollbackSuccessful, ...): the instances it did
    not replace are no longer scheduled to be
    """
    row = await _locked_refresh(db, refresh_id)
    if row is None or row.status not in lifecycle.REFRESH_ACTIVE:
        await db.rollback()
        return False
    _end(row, status, reason, now)
    if status in (lifecycle.REFRESH_SUCCESSFUL, lifecycle.REFRESH_ROLLBACK_SUCCESSFUL):
        row.percentage_complete, row.instances_to_update = 100, 0
    await _clear_rebalance(db, row.instance_ids)
    await db.commit()
    return True


async def cancel_refresh(db: AsyncSession, refresh_id, now: datetime) -> InstanceRefresh | None:
    """
    Like AWS CancelInstanceRefresh: a refresh that has not started is Cancelled; one in progress
    is Cancelling until the replacements already started are done. The configuration of the
    group is not changed back (a rollback does that).
    """
    row = await _locked_refresh(db, refresh_id)
    if row is None:
        await db.rollback()
        return None
    if row.status == lifecycle.REFRESH_PENDING:
        _end(row, lifecycle.REFRESH_CANCELLED, "Cancelled via the API before it started", now)
    elif row.status == lifecycle.REFRESH_IN_PROGRESS:
        row.status, row.status_reason, row.checkpoint_until = (
            lifecycle.REFRESH_CANCELLING, "Cancelled via the API: waiting for the replacements in progress", None)
    else:
        status = row.status
        await db.rollback()
        raise Conflict(f"Only a refresh that is Pending or InProgress can be cancelled; this one is {status}")
    await db.commit()
    await db.refresh(row)
    return row


async def _roll_back(db: AsyncSession, row: InstanceRefresh, reason: str) -> None:
    """The configuration of the group goes back; its instances of the refresh are replaced back"""
    group = await _locked_group(db, row.autoscaling_group_id)
    if group is not None:
        group.launch_template_id = row.previous_launch_template_id
        group.launch_template_version = row.previous_launch_template_version
    await _clear_rebalance(db, row.instance_ids)
    row.status, row.status_reason = lifecycle.REFRESH_ROLLBACK_IN_PROGRESS, reason
    row.instance_ids, row.target_launch_template_id, row.target_launch_template_version = None, None, None
    row.instances_to_update, row.percentage_complete, row.last_checkpoint, row.checkpoint_until = 0, 0, 0, None


async def rollback_refresh(db: AsyncSession, refresh_id) -> InstanceRefresh | None:
    """Like AWS RollbackInstanceRefresh: only a refresh with a desired configuration that has not ended"""
    row = await _locked_refresh(db, refresh_id)
    if row is None:
        await db.rollback()
        return None
    if row.status not in (lifecycle.REFRESH_PENDING, lifecycle.REFRESH_IN_PROGRESS):
        status = row.status
        await db.rollback()
        raise Conflict(f"Only a refresh that is Pending or InProgress can be rolled back; this one is {status}")
    if row.previous_launch_template_id is None:
        await db.rollback()
        raise Conflict("The refresh has no desired configuration: there is nothing to roll back to")
    await _roll_back(db, row, "Rollback requested via the API")
    await db.commit()
    await db.refresh(row)
    return row


async def launch_failed(db: AsyncSession, vm_id, reason: str, now: datetime) -> InstanceRefresh | None:
    """
    An instance the refresh launched failed: the refresh fails (and rolls back with
    auto_rollback); a rollback that fails is RollbackFailed. Only instances of the version the
    refresh replaces with count, not the ones it replaces.
    """
    inst = (await db.execute(
        select(Instance).where(Instance.instance_id == uuid.UUID(str(vm_id)))
    )).scalars().first()
    if inst is None or inst.autoscaling_group_id is None:
        return None
    row = await active_refresh(db, inst.autoscaling_group_id, for_update=True)
    if (row is None or row.instance_ids is None or str(vm_id) in row.instance_ids
            or (inst.launch_template_id, inst.launch_template_version)
            != (row.target_launch_template_id, row.target_launch_template_version)):
        await db.rollback()
        return None
    return await _fail(db, row, f"An instance failed to launch: {reason}", now)


async def fail_refresh(db: AsyncSession, refresh_id, reason: str, now: datetime) -> InstanceRefresh | None:
    """Like launch_failed, for a reason the controller found (an instance of the refresh is unhealthy)"""
    row = await _locked_refresh(db, refresh_id)
    if row is None or row.status not in lifecycle.REFRESH_ACTIVE:
        await db.rollback()
        return None
    return await _fail(db, row, reason, now)


async def _fail(db: AsyncSession, row: InstanceRefresh, reason: str, now: datetime) -> InstanceRefresh:
    if row.status == lifecycle.REFRESH_ROLLBACK_IN_PROGRESS:
        _end(row, lifecycle.REFRESH_ROLLBACK_FAILED, reason, now)
        await _clear_rebalance(db, row.instance_ids)
    elif row.status == lifecycle.REFRESH_IN_PROGRESS and row.auto_rollback and row.previous_launch_template_id:
        await _roll_back(db, row, f"{reason}; rolling back")
    else:
        _end(row, lifecycle.REFRESH_FAILED, reason, now)
        await _clear_rebalance(db, row.instance_ids)
    await db.commit()
    await db.refresh(row)
    return row


async def recommend_rebalance(db: AsyncSession, vm_ids, now: datetime) -> None:
    """Instances scheduled to be replaced (maximum instance lifetime)"""
    ids = [uuid.UUID(str(v)) for v in vm_ids]
    if ids:
        await db.execute(
            update(Instance).where(Instance.instance_id.in_(ids), Instance.rebalance_recommended_at.is_(None))
            .values(rebalance_recommended_at=now).execution_options(synchronize_session=False)
        )
        await db.commit()
