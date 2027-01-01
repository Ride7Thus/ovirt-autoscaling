"""
Load balancer pools of groups (lb_attachment), the pool members of instances
(instance_lb_member), and the instance changes that go with them: health status, standby.
"""
import uuid
from datetime import datetime, timedelta

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.db.crud import Conflict
from ovirt_autoscaling.db.models import AutoScalingGroup, Instance, InstanceLbMember, LbAttachment, ScalingActivity

ADDED = "Added"
REMOVING = "Removing"
MEMBER_IN_SERVICE = "InService"
MEMBER_DRAINING = "Draining"


# ----------------------------------------------------------------------
# Attachments
# ----------------------------------------------------------------------

async def list_attachments(db: AsyncSession, group_id=None) -> list[LbAttachment]:
    query = select(LbAttachment).order_by(LbAttachment.created_at, LbAttachment.id)
    if group_id is not None:
        query = query.where(LbAttachment.autoscaling_group_id == group_id)
    return list((await db.execute(query)).scalars().all())


async def get_attachment(db: AsyncSession, attachment_id) -> LbAttachment | None:
    return (await db.execute(select(LbAttachment).where(LbAttachment.id == attachment_id))).scalars().first()


async def create_attachment(db: AsyncSession, group_id, values: dict) -> LbAttachment:
    row = LbAttachment(id=uuid.uuid4(), autoscaling_group_id=group_id, state=ADDED, **values)
    db.add(row)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict(f"The group already uses port {values['protocol_port']} of pool {values['pool_id']}") from None
    await db.refresh(row)
    return row


async def update_attachment(db: AsyncSession, attachment_id, values: dict) -> LbAttachment | None:
    row = await get_attachment(db, attachment_id)
    if row is None:
        return None
    if row.state == REMOVING:
        raise Conflict("The pool is being removed from the group")
    for key, value in values.items():
        setattr(row, key, value)
    await db.commit()
    await db.refresh(row)
    return row


async def remove_attachment(db: AsyncSession, attachment_id) -> LbAttachment | None:
    """The members are deregistered by the controller, then the attachment is deleted"""
    row = await get_attachment(db, attachment_id)
    if row is None:
        return None
    row.state = REMOVING
    await db.commit()
    await db.refresh(row)
    return row


async def delete_attachment(db: AsyncSession, attachment_id) -> None:
    await db.execute(delete(LbAttachment).where(LbAttachment.id == attachment_id))
    await db.commit()


async def member_counts(db: AsyncSession, attachment_ids) -> dict:
    """{attachment id: {member state: count}}"""
    if not attachment_ids:
        return {}
    rows = (await db.execute(
        select(InstanceLbMember.attachment_id, InstanceLbMember.state, func.count())
        .where(InstanceLbMember.attachment_id.in_(list(attachment_ids)))
        .group_by(InstanceLbMember.attachment_id, InstanceLbMember.state)
    )).all()
    counts: dict = {}
    for attachment_id, state, count in rows:
        counts.setdefault(str(attachment_id), {})[state] = count
    return counts


# ----------------------------------------------------------------------
# Members
# ----------------------------------------------------------------------

async def members_of_group(db: AsyncSession, group_id) -> list[InstanceLbMember]:
    return list((await db.execute(
        select(InstanceLbMember).where(InstanceLbMember.autoscaling_group_id == group_id)
        .order_by(InstanceLbMember.created_at, InstanceLbMember.id)
    )).scalars().all())


async def members_of_attachment(db: AsyncSession, attachment_id) -> list[InstanceLbMember]:
    return list((await db.execute(
        select(InstanceLbMember).where(InstanceLbMember.attachment_id == attachment_id)
        .order_by(InstanceLbMember.created_at, InstanceLbMember.id)
    )).scalars().all())


async def members_of_instance(db: AsyncSession, vm_id) -> list[InstanceLbMember]:
    return list((await db.execute(
        select(InstanceLbMember).where(InstanceLbMember.instance_id == vm_id)
    )).scalars().all())


async def add_member(db: AsyncSession, **values) -> InstanceLbMember:
    row = InstanceLbMember(id=uuid.uuid4(), **values)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def update_member(db: AsyncSession, row_id, **values) -> None:
    await db.execute(update(InstanceLbMember).where(InstanceLbMember.id == row_id).values(**values)
                     .execution_options(synchronize_session=False))
    await db.commit()


async def delete_member(db: AsyncSession, row_id) -> None:
    await db.execute(delete(InstanceLbMember).where(InstanceLbMember.id == row_id))
    await db.commit()


# ----------------------------------------------------------------------
# Instances: health, standby
# ----------------------------------------------------------------------

async def _locked(db: AsyncSession, vm_id) -> Instance | None:
    return (await db.execute(
        select(Instance).where(Instance.instance_id == vm_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()


async def _group(db: AsyncSession, group_id) -> AutoScalingGroup | None:
    return (await db.execute(select(AutoScalingGroup).where(AutoScalingGroup.id == group_id))).scalars().first()


async def _replacement_of(db: AsyncSession, vm_id) -> Instance | None:
    """The instance launched to replace vm_id, while it is not failed"""
    return (await db.execute(
        select(Instance).where(Instance.replacement_of == vm_id, Instance.status != lifecycle.FAILED_STATUS)
    )).scalars().first()


def _in_service(inst: Instance) -> bool:
    return inst.lifecycle_state == lifecycle.IN_SERVICE and inst.status not in lifecycle.NOT_SERVING


def _set_healthy(inst: Instance) -> None:
    inst.health_status, inst.health_status_reason, inst.health_status_source = lifecycle.HEALTHY, None, None


async def set_health(db: AsyncSession, vm_id, health_status: str, respect_grace_period: bool, now: datetime,
                     reason: str = "Set via the API") -> Instance | None:
    """
    Like AWS SetInstanceHealth. Unhealthy: the instance in service is replaced (as one that
    failed its health check); Healthy takes that back until the replacement has started.
    """
    inst = await _locked(db, vm_id)
    if inst is None:
        return None
    if inst.autoscaling_group_id is None:
        raise Conflict("The instance is not in an autoscaling group")
    if health_status == lifecycle.UNHEALTHY:
        if not _in_service(inst):
            raise Conflict(f"Only an instance in service can be set unhealthy; this one is {inst.lifecycle_state}")
        if respect_grace_period and inst.provisioned_at is not None:
            group = await _group(db, inst.autoscaling_group_id)
            grace = group.health_check_grace_period if group else 0
            until = inst.provisioned_at + timedelta(seconds=grace)
            if now < until:
                raise Conflict(f"The instance is in the health check grace period of its group until "
                               f"{until.isoformat()}: set should_respect_grace_period to false")
        if inst.health_status != lifecycle.UNHEALTHY:
            inst.health_status, inst.health_status_reason = lifecycle.UNHEALTHY, reason
        # also when a health check marked it before: now it was asked for
        inst.health_status_source = lifecycle.SOURCE_API
    elif inst.health_status == lifecycle.UNHEALTHY:
        if not _in_service(inst) or await _replacement_of(db, vm_id) is not None:
            raise Conflict("The replacement of the instance has started")
        _set_healthy(inst)
    await db.commit()
    await db.refresh(inst)
    return inst


async def mark_unhealthy(db: AsyncSession, vm_id, reason: str) -> bool:
    """A failed health check: only an instance in service that is healthy"""
    result = await db.execute(
        update(Instance)
        .where(Instance.instance_id == vm_id, Instance.lifecycle_state == lifecycle.IN_SERVICE,
               Instance.status.notin_(lifecycle.NOT_SERVING), Instance.health_status == lifecycle.HEALTHY)
        .values(health_status=lifecycle.UNHEALTHY, health_status_reason=reason,
                health_status_source=lifecycle.SOURCE_HEALTH_CHECK)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return result.rowcount > 0


async def mark_healthy(db: AsyncSession, vm_id) -> bool:
    """
    Good health checks again: takes back the mark of a health check on an instance in service,
    not the one of set-health, and not once its replacement has started
    """
    inst = await _locked(db, vm_id)
    if (inst is None or not _in_service(inst) or inst.health_status != lifecycle.UNHEALTHY
            or inst.health_status_source != lifecycle.SOURCE_HEALTH_CHECK
            or await _replacement_of(db, vm_id) is not None):
        await db.rollback()
        return False
    _set_healthy(inst)
    await db.commit()
    return True


async def _change_desired(db: AsyncSession, group_id, delta: int, refusal: str) -> None:
    bound = (AutoScalingGroup.desired_capacity > AutoScalingGroup.min_size if delta < 0
             else AutoScalingGroup.desired_capacity < AutoScalingGroup.max_size)
    result = await db.execute(
        update(AutoScalingGroup)
        .where(AutoScalingGroup.id == group_id, bound)
        .values(desired_capacity=AutoScalingGroup.desired_capacity + delta)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount == 0:
        await db.rollback()
        raise Conflict(refusal)


def _activity(inst: Instance, activity: str, description: str, cause: str, now: datetime,
              status: str) -> ScalingActivity:
    return ScalingActivity(
        id=uuid.uuid4(), autoscaling_group_id=inst.autoscaling_group_id, instance_id=inst.instance_id,
        activity=activity, description=description, cause=cause, status=status, started_at=now,
        ended_at=None if status == lifecycle.IN_PROGRESS else now,
    )


async def enter_standby(db: AsyncSession, vm_id, decrement_desired_capacity: bool, now: datetime,
                        description: str) -> Instance | None:
    """
    Like AWS EnterStandby: the instance stays but no longer serves nor counts; with pool
    members it is EnteringStandby while they are deregistered, otherwise Standby right away.
    Without decrement_desired_capacity the group launches a replacement.
    """
    inst = await _locked(db, vm_id)
    if inst is None:
        return None
    if inst.autoscaling_group_id is None:
        raise Conflict("The instance is not in an autoscaling group")
    if not _in_service(inst):
        raise Conflict(f"Only an instance in service can enter standby; this one is {inst.lifecycle_state}")
    if decrement_desired_capacity:
        await _change_desired(db, inst.autoscaling_group_id, -1,
                              "The group is at min_size: lower min_size to enter standby with "
                              "decrement_desired_capacity")
    members = (await db.execute(
        select(func.count()).select_from(InstanceLbMember).where(InstanceLbMember.instance_id == vm_id)
    )).scalar_one()
    inst.status = lifecycle.STANDBY_STATUS
    inst.lifecycle_state = lifecycle.ENTERING_STANDBY if members else lifecycle.STANDBY
    cause = ("the desired capacity was lowered by one" if decrement_desired_capacity
             else "the group launches a replacement")
    db.add(_activity(inst, lifecycle.ACTIVITY_ENTER_STANDBY, description, f"Moved to standby via the API; {cause}",
                     now, lifecycle.IN_PROGRESS if members else lifecycle.SUCCESSFUL))
    await db.commit()
    await db.refresh(inst)
    return inst


async def finish_entering_standby(db: AsyncSession, vm_id, now: datetime) -> bool:
    result = await db.execute(
        update(Instance).where(Instance.instance_id == vm_id, Instance.lifecycle_state == lifecycle.ENTERING_STANDBY)
        .values(lifecycle_state=lifecycle.STANDBY).execution_options(synchronize_session=False)
    )
    if result.rowcount:
        await db.execute(
            update(ScalingActivity)
            .where(ScalingActivity.instance_id == vm_id, ScalingActivity.activity == lifecycle.ACTIVITY_ENTER_STANDBY,
                   ScalingActivity.status == lifecycle.IN_PROGRESS)
            .values(status=lifecycle.SUCCESSFUL, ended_at=now).execution_options(synchronize_session=False)
        )
    await db.commit()
    return result.rowcount > 0


async def exit_standby(db: AsyncSession, vm_id, now: datetime, description: str) -> Instance | None:
    """
    Like AWS ExitStandby: desired_capacity goes up by one (409 at max_size) and the instance
    is Pending until it is registered in the pools of its group again, then InService
    """
    inst = await _locked(db, vm_id)
    if inst is None:
        return None
    if inst.lifecycle_state != lifecycle.STANDBY:
        raise Conflict(f"Only an instance in standby can leave it; this one is {inst.lifecycle_state}")
    await _change_desired(db, inst.autoscaling_group_id, +1,
                          "The group is at max_size: raise max_size to return the instance to service")
    inst.status, inst.lifecycle_state = "up", lifecycle.PENDING
    _set_healthy(inst)
    db.add(_activity(inst, lifecycle.ACTIVITY_EXIT_STANDBY, description,
                     "Moved out of standby via the API; the desired capacity was raised by one", now,
                     lifecycle.IN_PROGRESS))
    await db.commit()
    await db.refresh(inst)
    return inst


async def exiting_standby(db: AsyncSession) -> list[Instance]:
    """Instances that left standby and are not in service yet (Pending and provisioned)"""
    return list((await db.execute(
        select(Instance).where(Instance.lifecycle_state == lifecycle.PENDING, Instance.provisioned.is_(True),
                               Instance.status.notin_(lifecycle.NOT_SERVING))
    )).scalars().all())


async def finish_detach(db: AsyncSession, vm_id, now: datetime) -> bool:
    """Detaching -> the row of the instance is removed, its detach activity ends"""
    result = await db.execute(
        delete(Instance).where(Instance.instance_id == vm_id, Instance.lifecycle_state == lifecycle.DETACHING)
    )
    if result.rowcount:
        await db.execute(
            update(ScalingActivity)
            .where(ScalingActivity.instance_id == vm_id, ScalingActivity.activity == lifecycle.ACTIVITY_DETACH,
                   ScalingActivity.status == lifecycle.IN_PROGRESS)
            .values(status=lifecycle.SUCCESSFUL, ended_at=now).execution_options(synchronize_session=False)
        )
    await db.commit()
    return result.rowcount > 0
