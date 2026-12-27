"""The vNIC profiles the service makes for the NICs of groups (networks.py)"""
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ovirt_autoscaling.db.models import AutoScalingGroup, GroupVnicProfile, Instance


async def group_profiles(db: AsyncSession, group_id) -> list[GroupVnicProfile]:
    result = await db.execute(select(GroupVnicProfile).where(GroupVnicProfile.autoscaling_group_id == group_id)
                              .order_by(GroupVnicProfile.current.desc(), GroupVnicProfile.nic,
                                        GroupVnicProfile.created_at))
    return list(result.scalars().all())


async def add_profile(db: AsyncSession, group_id, nic: str, network_id, security_group_ids) -> GroupVnicProfile:
    row = GroupVnicProfile(autoscaling_group_id=group_id, nic=nic, network_id=network_id,
                           security_group_ids=security_group_ids, current=True)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def update_profile(db: AsyncSession, row_id, **values) -> None:
    await db.execute(update(GroupVnicProfile).where(GroupVnicProfile.id == row_id).values(**values))
    await db.commit()


async def retire(db: AsyncSession, row_ids: list) -> None:
    """The group no longer launches with these: they go once no VM uses them"""
    if row_ids:
        await update_profile_rows(db, row_ids, current=False)


async def update_profile_rows(db: AsyncSession, row_ids: list, **values) -> None:
    await db.execute(update(GroupVnicProfile).where(GroupVnicProfile.id.in_(row_ids)).values(**values))
    await db.commit()


async def delete_profile(db: AsyncSession, row_id) -> None:
    await db.execute(delete(GroupVnicProfile).where(GroupVnicProfile.id == row_id))
    await db.commit()


async def profiles_to_remove(db: AsyncSession) -> list[GroupVnicProfile]:
    """Profiles no longer current, or of groups that are gone"""
    groups = select(AutoScalingGroup.id)
    result = await db.execute(select(GroupVnicProfile).where(
        (GroupVnicProfile.current.is_(False)) | (GroupVnicProfile.autoscaling_group_id.not_in(groups))))
    return list(result.scalars().all())


async def current_profile_ids(db: AsyncSession) -> set[str]:
    result = await db.execute(select(GroupVnicProfile.vnic_profile_id).where(
        GroupVnicProfile.current.is_(True), GroupVnicProfile.autoscaling_group_id.in_(select(AutoScalingGroup.id))))
    return {str(profile_id) for profile_id in result.scalars().all() if profile_id is not None}


async def profile_ids_in_use(db: AsyncSession) -> set[str]:
    """The vNIC profiles of groups the instances were launched with"""
    result = await db.execute(select(Instance.vnic_profile_ids).where(Instance.vnic_profile_ids.is_not(None)))
    return {str(profile_id) for mapping in result.scalars().all() for profile_id in (mapping or {}).values()}
