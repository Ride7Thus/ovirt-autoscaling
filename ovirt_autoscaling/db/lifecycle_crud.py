"""
Lifecycle hooks and their actions, notification targets, the notifications of groups, scaling
activities, detaching and scale-in protection of instances.

Times are passed in (`now`): the controller's clock, so tests can move it.
"""
import secrets
import uuid
from datetime import datetime, timedelta

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling import lifecycle, secret_box
from ovirt_autoscaling.db.crud import Conflict, _complete_open_actions
from ovirt_autoscaling.db.models import (
    AutoScalingGroup,
    GroupNotification,
    Instance,
    InstanceLbMember,
    LifecycleAction,
    LifecycleHook,
    NotificationTarget,
    ScalingActivity,
)

TARGET_FIELDS = ("name", "type", "url", "topic_arn", "region", "endpoint_url", "access_key_id", "exchange",
                 "routing_key", "verify_tls", "ca_file", "secret")
HOOK_FIELDS = ("name", "transition", "default_result", "heartbeat_timeout", "notification_target_id",
               "notification_metadata")


def new_token() -> str:
    return secrets.token_urlsafe(32)


async def _commit_unique(db: AsyncSession, message: str) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise Conflict(message)


# ----------------------------
# Notification targets
# ----------------------------

async def list_targets(db: AsyncSession):
    return (await db.execute(select(NotificationTarget).order_by(NotificationTarget.name))).scalars().all()


async def get_target(db: AsyncSession, target_id):
    result = await db.execute(
        select(NotificationTarget).where(NotificationTarget.id == target_id).execution_options(populate_existing=True)
    )
    return result.scalars().first()


async def _check_target_name(db: AsyncSession, name: str, own_id=None) -> None:
    query = select(NotificationTarget.id).where(NotificationTarget.name == name)
    if own_id is not None:
        query = query.where(NotificationTarget.id != own_id)
    if (await db.execute(query)).first():
        raise Conflict(f"A notification target named {name} exists")


async def create_target(db: AsyncSession, data: dict):
    await _check_target_name(db, data["name"])
    target = NotificationTarget(**{key: data.get(key) for key in TARGET_FIELDS if key in data})
    target.secret = secret_box.encrypt(target.secret)
    db.add(target)
    await _commit_unique(db, f"A notification target named {data['name']} exists")
    await db.refresh(target)
    return target


async def update_target(db: AsyncSession, target_id, values: dict):
    """values: the complete new state (secret None keeps the stored one, '' removes it)"""
    target = await get_target(db, target_id)
    if target is None:
        return None
    await _check_target_name(db, values["name"], own_id=target.id)
    for key in TARGET_FIELDS:
        if key == "secret":
            if values.get("secret") is not None:
                target.secret = secret_box.encrypt(values["secret"]) or None
        elif key in values:
            setattr(target, key, values[key])
    await _commit_unique(db, f"A notification target named {values['name']} exists")
    await db.refresh(target)
    return target


async def target_users(db: AsyncSession, target_id) -> list[str]:
    """What uses the target: 'group/hook' of hooks and the groups whose notifications go to it"""
    hooks = (await db.execute(
        select(AutoScalingGroup.name, LifecycleHook.name)
        .join(AutoScalingGroup, AutoScalingGroup.id == LifecycleHook.autoscaling_group_id)
        .where(LifecycleHook.notification_target_id == target_id)
        .order_by(AutoScalingGroup.name, LifecycleHook.name)
    )).all()
    groups = (await db.execute(
        select(AutoScalingGroup.name)
        .join(GroupNotification, GroupNotification.autoscaling_group_id == AutoScalingGroup.id)
        .where(GroupNotification.notification_target_id == target_id)
        .order_by(AutoScalingGroup.name)
    )).scalars().all()
    return [f"lifecycle hook {group}/{hook}" for group, hook in hooks] + [f"notifications of {g}" for g in groups]


async def delete_target(db: AsyncSession, target_id):
    target = await get_target(db, target_id)
    if target is None:
        return None
    users = await target_users(db, target_id)
    if users:
        raise Conflict(f"The notification target is used by: {', '.join(users)}")
    await db.delete(target)
    await _commit_unique(db, "The notification target is used")
    return target


# ----------------------------
# Lifecycle hooks
# ----------------------------

async def list_hooks(db: AsyncSession, group_id, transition: str | None = None):
    query = select(LifecycleHook).where(LifecycleHook.autoscaling_group_id == group_id)
    if transition is not None:
        query = query.where(LifecycleHook.transition == transition)
    return (await db.execute(query.order_by(LifecycleHook.name))).scalars().all()


async def get_hook(db: AsyncSession, hook_id):
    result = await db.execute(
        select(LifecycleHook).where(LifecycleHook.id == hook_id).execution_options(populate_existing=True)
    )
    return result.scalars().first()


async def _check_hook_name(db: AsyncSession, group_id, name: str, own_id=None) -> None:
    query = select(LifecycleHook.id).where(LifecycleHook.autoscaling_group_id == group_id, LifecycleHook.name == name)
    if own_id is not None:
        query = query.where(LifecycleHook.id != own_id)
    if (await db.execute(query)).first():
        raise Conflict(f"The group has a lifecycle hook named {name}")


async def create_hook(db: AsyncSession, group_id, data: dict):
    await _check_hook_name(db, group_id, data["name"])
    hook = LifecycleHook(autoscaling_group_id=group_id, **{key: data[key] for key in HOOK_FIELDS if key in data})
    db.add(hook)
    await _commit_unique(db, f"The group has a lifecycle hook named {data['name']}")
    await db.refresh(hook)
    return hook


async def update_hook(db: AsyncSession, hook_id, changes: dict):
    """The new heartbeat timeout applies to the actions that start from now on"""
    hook = await get_hook(db, hook_id)
    if hook is None:
        return None
    if changes.get("name"):
        await _check_hook_name(db, hook.autoscaling_group_id, changes["name"], own_id=hook.id)
    for key in HOOK_FIELDS:
        if key in changes:
            setattr(hook, key, changes[key])
    await _commit_unique(db, f"The group has a lifecycle hook named {hook.name}")
    await db.refresh(hook)
    return hook


async def delete_hook(db: AsyncSession, hook_id, now: datetime):
    """
    Like AWS: its open actions are completed first, launching ones with ABANDON, terminating
    ones with CONTINUE
    """
    hook = await get_hook(db, hook_id)
    if hook is None:
        return None
    result = lifecycle.ABANDON if hook.transition == lifecycle.LAUNCHING else lifecycle.CONTINUE
    await db.execute(
        update(LifecycleAction)
        .where(LifecycleAction.lifecycle_hook_id == hook.id, LifecycleAction.result.is_(None))
        .values(result=result, completed_at=now, completed_by="hook deleted")
        .execution_options(synchronize_session=False)
    )
    await db.execute(
        update(LifecycleAction).where(LifecycleAction.lifecycle_hook_id == hook.id)
        .values(lifecycle_hook_id=None).execution_options(synchronize_session=False)
    )
    await db.delete(hook)
    await db.commit()
    return hook


# ----------------------------
# Lifecycle actions
# ----------------------------

async def start_actions(db: AsyncSession, inst: Instance, hooks, transition: str, now: datetime,
                        wait_state: str, from_states) -> list[LifecycleAction]:
    """
    Move the instance to wait_state (only from from_states) and start an action for every
    hook; [] when the instance was no longer in from_states (nothing is written then)
    """
    moved = await db.execute(
        update(Instance)
        .where(Instance.instance_id == inst.instance_id, Instance.lifecycle_state.in_(list(from_states)))
        .values(lifecycle_state=wait_state)
        .execution_options(synchronize_session=False)
    )
    if moved.rowcount == 0:
        await db.rollback()
        return []
    actions = []
    for hook in hooks:
        action = LifecycleAction(
            token=new_token(),
            lifecycle_hook_id=hook.id,
            lifecycle_hook_name=hook.name,
            instance_id=inst.instance_id,
            autoscaling_group_id=inst.autoscaling_group_id,
            transition=transition,
            started_at=now,
            expires_at=now + timedelta(seconds=hook.heartbeat_timeout),
            global_timeout_at=now + timedelta(seconds=lifecycle.global_timeout(hook.heartbeat_timeout)),
        )
        db.add(action)
        actions.append(action)
    await db.commit()
    for action in actions:
        await db.refresh(action)
    return actions


async def get_action(db: AsyncSession, token: str):
    result = await db.execute(
        select(LifecycleAction).where(LifecycleAction.token == token).execution_options(populate_existing=True)
    )
    return result.scalars().first()


async def actions_of_instance(db: AsyncSession, instance_id):
    result = await db.execute(
        select(LifecycleAction).where(LifecycleAction.instance_id == instance_id)
        .order_by(LifecycleAction.started_at, LifecycleAction.lifecycle_hook_name)
        .execution_options(populate_existing=True)
    )
    return result.scalars().all()


def _open(action: LifecycleAction | None) -> LifecycleAction:
    if action is None:
        raise LookupError("No such lifecycle action")
    if action.result is not None:
        raise Conflict(f"The lifecycle action was completed ({action.result}, {action.completed_by})")
    return action


async def complete_action(db: AsyncSession, token: str, result: str, now: datetime, by: str = "api"):
    """LookupError for an unknown token, Conflict for a completed action"""
    action = _open(await get_action(db, token))
    done = await db.execute(
        update(LifecycleAction)
        .where(LifecycleAction.id == action.id, LifecycleAction.result.is_(None))
        .values(result=result, completed_at=now, completed_by=by)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    if done.rowcount == 0:
        raise Conflict("The lifecycle action was completed meanwhile")
    return await get_action(db, token)


async def _open_instance_action(db: AsyncSession, instance_id, hook_name: str | None) -> LifecycleAction:
    """The open action of the instance (of hook_name, when it has several); LookupError, Conflict"""
    actions = [a for a in await actions_of_instance(db, instance_id) if a.result is None]
    if hook_name:
        actions = [a for a in actions if a.lifecycle_hook_name == hook_name]
    if not actions:
        raise LookupError("The instance has no open lifecycle action" + (f" of hook {hook_name}" if hook_name else ""))
    if len(actions) > 1:
        raise Conflict("The instance waits for several lifecycle hooks: name the hook")
    return actions[0]


async def complete_instance_action(db: AsyncSession, instance_id, hook_name: str | None, result: str,
                                   now: datetime, by: str = "api"):
    """The open action of the instance (of hook_name, when it has several); LookupError, Conflict"""
    action = await _open_instance_action(db, instance_id, hook_name)
    return await complete_action(db, action.token, result, now, by)


async def heartbeat_instance_action(db: AsyncSession, instance_id, hook_name: str | None, now: datetime):
    """heartbeat() of the open action of the instance (of hook_name, when it has several)"""
    action = await _open_instance_action(db, instance_id, hook_name)
    return await heartbeat(db, action.token, now)


async def heartbeat(db: AsyncSession, token: str, now: datetime):
    """Restart the heartbeat timeout (never past the global timeout); LookupError, Conflict"""
    action = _open(await get_action(db, token))
    hook = await get_hook(db, action.lifecycle_hook_id) if action.lifecycle_hook_id else None
    timeout = hook.heartbeat_timeout if hook else (action.expires_at - action.started_at).total_seconds()
    action.expires_at = min(now + timedelta(seconds=timeout), action.global_timeout_at)
    await db.commit()
    return await get_action(db, token)


async def expire_actions(db: AsyncSession, now: datetime) -> list[LifecycleAction]:
    """Open actions whose heartbeat or global timeout ran out get the default result of their hook"""
    rows = (await db.execute(
        select(LifecycleAction, LifecycleHook.default_result)
        .outerjoin(LifecycleHook, LifecycleHook.id == LifecycleAction.lifecycle_hook_id)
        .where(LifecycleAction.result.is_(None),
               (LifecycleAction.expires_at <= now) | (LifecycleAction.global_timeout_at <= now))
        .execution_options(populate_existing=True)
    )).all()
    for action, default in rows:
        action.result = default or lifecycle.ABANDON
        action.completed_at = now
        action.completed_by = "timeout"
    await db.commit()
    return [action for action, _ in rows]


async def waiting_instances(db: AsyncSession):
    """Instances in Pending:Wait / Terminating:Wait, with their actions"""
    instances = (await db.execute(
        select(Instance).where(Instance.lifecycle_state.in_([lifecycle.PENDING_WAIT, lifecycle.TERMINATING_WAIT]))
        .execution_options(populate_existing=True)
    )).scalars().all()
    if not instances:
        return []
    actions = (await db.execute(
        select(LifecycleAction).where(LifecycleAction.instance_id.in_([i.instance_id for i in instances]))
        .execution_options(populate_existing=True)
    )).scalars().all()
    by_instance: dict = {}
    for action in actions:
        by_instance.setdefault(action.instance_id, []).append(action)
    return [(inst, [a for a in by_instance.get(inst.instance_id, []) if a.transition == _transition(inst)])
            for inst in instances]


def _transition(inst: Instance) -> str:
    return lifecycle.LAUNCHING if inst.lifecycle_state == lifecycle.PENDING_WAIT else lifecycle.TERMINATING_TRANSITION


async def unnotified_actions(db: AsyncSession):
    """Open actions whose message did not reach the target (resent after a restart)"""
    result = await db.execute(
        select(LifecycleAction).where(LifecycleAction.result.is_(None), LifecycleAction.notified_at.is_(None),
                                      LifecycleAction.lifecycle_hook_id.is_not(None))
    )
    return result.scalars().all()


async def mark_notified(db: AsyncSession, action_id, now: datetime) -> None:
    await db.execute(update(LifecycleAction).where(LifecycleAction.id == action_id).values(notified_at=now)
                     .execution_options(synchronize_session=False))
    await db.commit()


async def cancel_actions(db: AsyncSession, instance_id, now: datetime, by: str = "cancelled") -> None:
    await _complete_open_actions(db, instance_id, lifecycle.ABANDON, by, now)
    await db.commit()


# ----------------------------
# Notifications of groups
# ----------------------------

async def list_group_notifications(db: AsyncSession, group_id):
    result = await db.execute(
        select(GroupNotification).where(GroupNotification.autoscaling_group_id == group_id)
        .order_by(GroupNotification.created_at).execution_options(populate_existing=True)
    )
    return result.scalars().all()


async def put_group_notification(db: AsyncSession, group_id, target_id, events: list[str]):
    row = (await db.execute(
        select(GroupNotification).where(GroupNotification.autoscaling_group_id == group_id,
                                        GroupNotification.notification_target_id == target_id)
    )).scalars().first()
    if row is None:
        row = GroupNotification(autoscaling_group_id=group_id, notification_target_id=target_id, events=events)
        db.add(row)
    else:
        row.events = events
    await _commit_unique(db, "The notification was changed meanwhile")
    await db.refresh(row)
    return row


async def delete_group_notification(db: AsyncSession, group_id, target_id) -> bool:
    result = await db.execute(
        delete(GroupNotification).where(GroupNotification.autoscaling_group_id == group_id,
                                        GroupNotification.notification_target_id == target_id)
    )
    await db.commit()
    return result.rowcount > 0


async def targets_for_event(db: AsyncSession, group_id, event: str) -> list[NotificationTarget]:
    rows = (await db.execute(
        select(GroupNotification, NotificationTarget)
        .join(NotificationTarget, NotificationTarget.id == GroupNotification.notification_target_id)
        .where(GroupNotification.autoscaling_group_id == group_id)
    )).all()
    return [target for row, target in rows if event in (row.events or [])]


# ----------------------------
# Scaling activities
# ----------------------------

async def add_activity(db: AsyncSession, group_id, activity: str, description: str, now: datetime, *,
                       instance_id=None, cause: str | None = None, status: str = lifecycle.IN_PROGRESS,
                       status_message: str | None = None) -> ScalingActivity:
    row = ScalingActivity(
        id=uuid.uuid4(), autoscaling_group_id=group_id, instance_id=instance_id, activity=activity,
        description=description, cause=cause, status=status, status_message=status_message, started_at=now,
        ended_at=None if status == lifecycle.IN_PROGRESS else now,
    )
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def finish_activity(db: AsyncSession, instance_id, activity: str, status: str, now: datetime,
                          status_message: str | None = None) -> int:
    """End the activities of the instance still in progress; the number ended"""
    values = {"status": status, "ended_at": now}
    if status_message is not None:
        values["status_message"] = status_message
    result = await db.execute(
        update(ScalingActivity)
        .where(ScalingActivity.instance_id == instance_id, ScalingActivity.activity == activity,
               ScalingActivity.status == lifecycle.IN_PROGRESS)
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    await db.commit()
    return result.rowcount


async def activity_in_progress(db: AsyncSession, instance_id, activity: str) -> bool:
    return (await db.execute(
        select(func.count()).select_from(ScalingActivity)
        .where(ScalingActivity.instance_id == instance_id, ScalingActivity.activity == activity,
               ScalingActivity.status == lifecycle.IN_PROGRESS)
    )).scalar_one() > 0


async def list_activities(db: AsyncSession, group_id, limit: int = 100):
    """The newest first; of all groups when group_id is None"""
    query = select(ScalingActivity)
    if group_id is not None:
        query = query.where(ScalingActivity.autoscaling_group_id == group_id)
    result = await db.execute(query.order_by(ScalingActivity.started_at.desc(), ScalingActivity.id).limit(limit))
    return result.scalars().all()


async def purge_activities(db: AsyncSession, before: datetime) -> int:
    result = await db.execute(delete(ScalingActivity).where(ScalingActivity.started_at < before))
    await db.commit()
    return result.rowcount


# ----------------------------
# Instances: detach, scale-in protection
# ----------------------------

async def _locked_instance(db: AsyncSession, instance_id):
    return (await db.execute(
        select(Instance).where(Instance.instance_id == instance_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()


async def detach_instance(db: AsyncSession, instance_id, decrement_desired_capacity: bool, now: datetime,
                          description: str):
    """
    Like AWS DetachInstances: the VM keeps running outside the group, its row is removed.
    Only an instance in service; Conflict otherwise or at min_size with decrement. Returns a
    copy of the instance as it was (None when it does not exist). An instance registered in
    load balancer pools is Detaching instead: the controller drains and deregisters it, then
    removes the row and ends the activity.
    """
    inst = await _locked_instance(db, instance_id)
    if inst is None:
        return None
    if inst.autoscaling_group_id is None:
        raise Conflict("The instance is not in an autoscaling group")
    if inst.lifecycle_state != lifecycle.IN_SERVICE or inst.status in lifecycle.NOT_SERVING:
        raise Conflict(f"Only an instance in service can be detached; this one is {inst.lifecycle_state}")
    if decrement_desired_capacity:
        result = await db.execute(
            update(AutoScalingGroup)
            .where(AutoScalingGroup.id == inst.autoscaling_group_id,
                   AutoScalingGroup.desired_capacity > AutoScalingGroup.min_size)
            .values(desired_capacity=AutoScalingGroup.desired_capacity - 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount == 0:
            await db.rollback()
            raise Conflict("The group is at min_size: lower min_size to detach with decrement_desired_capacity")
    members = (await db.execute(
        select(func.count()).select_from(InstanceLbMember).where(InstanceLbMember.instance_id == inst.instance_id)
    )).scalar_one()
    cause = ("the desired capacity was lowered by one" if decrement_desired_capacity
             else "the group launches a replacement")
    db.add(ScalingActivity(
        id=uuid.uuid4(), autoscaling_group_id=inst.autoscaling_group_id, instance_id=inst.instance_id,
        activity=lifecycle.ACTIVITY_DETACH, description=description, cause=f"Detached via the API; {cause}",
        status=lifecycle.IN_PROGRESS if members else lifecycle.SUCCESSFUL, started_at=now,
        ended_at=None if members else now,
    ))
    await db.execute(delete(LifecycleAction).where(LifecycleAction.instance_id == inst.instance_id))
    if members:
        inst.status, inst.lifecycle_state = lifecycle.DETACHING_STATUS, lifecycle.DETACHING
        await db.commit()
        await db.refresh(inst)
        return inst
    snapshot = {column.name: getattr(inst, column.name) for column in Instance.__table__.columns}
    await db.delete(inst)
    await db.commit()
    return Instance(**snapshot)


async def set_protection(db: AsyncSession, instance_id, protected: bool):
    inst = await _locked_instance(db, instance_id)
    if inst is None:
        return None
    inst.protected_from_scale_in = protected
    await db.commit()
    await db.refresh(inst)
    return inst


async def count_open_actions(db: AsyncSession, group_id) -> int:
    return (await db.execute(
        select(func.count()).select_from(LifecycleAction)
        .where(LifecycleAction.autoscaling_group_id == group_id, LifecycleAction.result.is_(None))
    )).scalar_one()
