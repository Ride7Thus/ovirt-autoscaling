"""The affinity groups the service makes for autoscaling groups (affinity.py)"""
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling.db.models import AutoScalingGroup, GroupAffinityGroup, Instance


async def group_rows(db: AsyncSession, group_id) -> list[GroupAffinityGroup]:
    """The current one first"""
    result = await db.execute(select(GroupAffinityGroup).where(GroupAffinityGroup.autoscaling_group_id == group_id)
                              .order_by(GroupAffinityGroup.current.desc(), GroupAffinityGroup.created_at))
    return list(result.scalars().all())


async def add_row(db: AsyncSession, group_id, cluster_id) -> GroupAffinityGroup:
    row = GroupAffinityGroup(autoscaling_group_id=group_id, cluster_id=cluster_id, current=True)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def update_row(db: AsyncSession, row_id, **values) -> None:
    await db.execute(update(GroupAffinityGroup).where(GroupAffinityGroup.id == row_id).values(**values))
    await db.commit()


async def delete_row(db: AsyncSession, row_id) -> None:
    await db.execute(delete(GroupAffinityGroup).where(GroupAffinityGroup.id == row_id))
    await db.commit()


async def rows_to_remove(db: AsyncSession) -> list[GroupAffinityGroup]:
    """No longer current, or of groups that are gone"""
    groups = select(AutoScalingGroup.id)
    result = await db.execute(select(GroupAffinityGroup).where(
        (GroupAffinityGroup.current.is_(False)) | (GroupAffinityGroup.autoscaling_group_id.not_in(groups))))
    return list(result.scalars().all())


async def ids_in_use(db: AsyncSession) -> set[str]:
    """The affinity groups the instances were put in"""
    result = await db.execute(select(Instance.affinity_group_ids).where(Instance.affinity_group_ids.is_not(None)))
    return {str(group_id) for ids in result.scalars().all() for group_id in ids or []}


async def instance_ids(db: AsyncSession, group_id) -> list:
    result = await db.execute(select(Instance.instance_id).where(Instance.autoscaling_group_id == group_id))
    return list(result.scalars().all())


async def set_instance_groups(db: AsyncSession, instance_id, group_ids) -> None:
    await db.execute(update(Instance).where(Instance.instance_id == instance_id)
                     .values(affinity_group_ids=sorted(group_ids) or None))
    await db.commit()
