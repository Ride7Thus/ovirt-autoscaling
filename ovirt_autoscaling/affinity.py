"""
The affinity groups of autoscaling groups, like the placement groups of AWS.

The affinity setting of a group names existing affinity groups of its cluster, or a rule the
service keeps an affinity group of its own for:

- named asg-<group>, its description says it is managed by the service for the group; changed
  by hand it is set right again, it is renamed with the group and removed with it;
- its rule between VMs is "on different hosts" (spread) or "on one host" (together), soft or
  hard (enforcing);
- its members are the VMs of the group and no others.

Existing affinity groups are never changed but for the VMs of the group in them. Those of the
launch template version (placement) are not touched here.

A VM is put in its affinity groups before its first start, a changed setting applies to the
running VMs at once; the engine may then migrate them (its affinity rules enforcer). Nothing
refuses to put a VM in an affinity group: with a hard rule the engine refuses its start when no
host satisfies it, and the instance waits for one (ScalingController._wait_for_host).

An affinity group belongs to one cluster. When the group launches in another cluster, it gets a
new affinity group there; the former one is renamed, and goes once its last VM did.
"""
import logging
import re
from dataclasses import replace

import ovirtsdk4 as sdk

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.db import affinity_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.launch import LaunchSpec
from ovirt_autoscaling.networks import owner

logger = logging.getLogger(__name__)

TOGETHER = "together"
MAX_NAME = 255
# What the engine takes in the name of an affinity group (ValidI18NName)
_INVALID = re.compile(r"[^\w.-]")


class AffinityError(Exception):
    """An affinity group of a group cannot be made or kept, or does not exist"""


def affinity_name(group_name: str, group_id) -> str:
    """asg-<group>; with the id of the group when its name has characters the engine does not take"""
    name = f"asg-{group_name}"
    if len(name) <= MAX_NAME and not _INVALID.search(name):
        return name
    return f"{_INVALID.sub('-', name)[:MAX_NAME - 37]}-{group_id}"


def former_name(name: str, row_id) -> str:
    """Of the affinity group in a former cluster: the name is unique in the engine, the new one gets it"""
    return f"{name[:MAX_NAME - 9]}-{str(row_id)[:8]}"


def with_group_affinity(launch: LaunchSpec | None, affinity_group_ids) -> LaunchSpec | None:
    """The launch template version with the affinity groups of the setting of the group"""
    if launch is None or not affinity_group_ids:
        return launch
    return replace(launch, group_affinity=tuple(sorted(str(i) for i in affinity_group_ids)))


class GroupAffinity:
    """ovirt is a callable (the controller replaces its client in tests)"""

    def __init__(self, ovirt):
        self._ovirt = ovirt

    @property
    def ovirt(self):
        return self._ovirt()

    async def reconcile(self, group, cluster_id) -> dict[str, set[str]]:
        """
        The affinity groups new VMs of the group are put in, launched in the cluster ->
        their members. The one of the service exists as it should. Raises AffinityError.
        """
        setting = getattr(group, "affinity", None) or {}
        rule = setting.get("rule")
        async with get_db() as db:
            rows = await affinity_crud.group_rows(db, group.id)
            current = None
            if rule:
                # back in a former cluster, or with a rule again: its affinity group is current again
                current = next((row for row in rows if str(row.cluster_id) == str(cluster_id)), None)
            for row in rows:
                if row.current != (row is current):
                    row.current = row is current
                    await affinity_crud.update_row(db, row.id, current=row.current)
            if rule and current is None:
                current = await affinity_crud.add_row(db, group.id, cluster_id)
        if rule:
            for row in rows:
                if row is not current:
                    await self._ensure(group, row, setting)
            affinity_group_id, members = await self._ensure(group, current, setting)
            return {affinity_group_id: members}

        found = {}
        for affinity_group_id in setting.get("affinity_group_ids") or []:
            try:
                existing = await self.ovirt.get_affinity_group(cluster_id, affinity_group_id)
            except sdk.Error as e:
                raise AffinityError(f"Affinity group {affinity_group_id}: {e}") from e
            if existing is None:
                raise AffinityError(f"The cluster {cluster_id} the VMs are launched in has no affinity group "
                                    f"{affinity_group_id}")
            found[str(affinity_group_id)] = existing["members"]
        return found

    async def _ensure(self, group, row, setting: dict) -> tuple[str | None, set[str]]:
        """The affinity group of the row exists (made only when current) as the setting says: its id and members"""
        name = affinity_name(group.name, group.id)
        if not row.current:
            name = former_name(name, row.id)
        description = owner(group.id)
        positive, enforcing = setting["rule"] == TOGETHER, bool(setting.get("enforcing"))
        ctx = f"[{group.name}] Affinity group {name}"
        try:
            found = (await self.ovirt.get_affinity_group(row.cluster_id, row.affinity_group_id)
                     if row.affinity_group_id else None)
            if found is None:
                if not row.current:
                    return None, set()
                found = await self._find_own(ctx, name, description, row.cluster_id)
            if found is None:
                try:
                    affinity_group_id = await self.ovirt.add_affinity_group(row.cluster_id, name, description,
                                                                            positive, enforcing)
                except sdk.Error:
                    # the request may have made it before it failed
                    found = await self._find_own(ctx, name, description, row.cluster_id)
                    if found is None:
                        raise
                else:
                    logger.info(f"{ctx} made in cluster {row.cluster_id}: {setting['rule']}, "
                                f"{'hard' if enforcing else 'soft'}")
                    found = {"id": affinity_group_id, "members": set(), "name": name, "description": description,
                             "positive": positive, "enforcing": enforcing}
            if (found["name"], found["description"], found["positive"], found["enforcing"]) != (
                    name, description, positive, enforcing):
                await self.ovirt.update_affinity_group(row.cluster_id, found["id"], name, description, positive,
                                                       enforcing)
                logger.info(f"{ctx}: name, description or rule set again: {setting['rule']}, "
                            f"{'hard' if enforcing else 'soft'}")
        except sdk.Error as e:
            raise AffinityError(f"{ctx}: {e}") from e

        values = {}
        if str(row.affinity_group_id or "") != str(found["id"]):
            values["affinity_group_id"] = found["id"]
        if row.name != name:
            values["name"] = name
        if values:
            async with get_db() as db:
                await affinity_crud.update_row(db, row.id, **values)
        return str(found["id"]), found["members"]

    async def _find_own(self, ctx: str, name: str, description: str, cluster_id) -> dict | None:
        found = await self.ovirt.find_affinity_group(name)
        if found is None:
            return None
        if found["description"] != description or found["cluster_id"] != str(cluster_id):
            raise AffinityError(f"{ctx}: the engine has an affinity group of this name that is not the group's: "
                                f"rename it, or the group")
        return await self.ovirt.get_affinity_group(cluster_id, found["id"])

    async def sync_members(self, group, instances, cluster_id, targets: dict[str, set[str]], launch_of) -> None:
        """
        The VMs of the group are in the affinity groups of its setting (targets, of reconcile) and
        left those of a former one. launch_of(instance) tells (its cluster id, the affinity groups
        of its launch template version): a VM of another cluster cannot be in them.
        """
        setting = getattr(group, "affinity", None) or {}
        if not setting and not any(inst.affinity_group_ids for inst in instances):
            return
        async with get_db() as db:
            rows = [row for row in await affinity_crud.group_rows(db, group.id) if row.affinity_group_id]
        clusters = {str(row.affinity_group_id): str(row.cluster_id) for row in rows}
        former = {str(row.affinity_group_id) for row in rows if not row.current} if setting.get("rule") else set()
        for inst in instances:
            iid = str(inst.instance_id)
            have = {str(i) for i in inst.affinity_group_ids or []}
            inst_cluster, of_version = await launch_of(inst)
            inst_cluster = str(inst_cluster or cluster_id)
            if inst.lifecycle_state == lifecycle.DETACHING:
                wanted = set()
            elif inst_cluster == str(cluster_id):
                wanted = set(targets)
            else:
                wanted = have & former
            now = set(have)
            for affinity_group_id in sorted(wanted | have):
                try:
                    if affinity_group_id not in wanted:
                        if affinity_group_id not in of_version:
                            await self.ovirt.remove_affinity_member(clusters.get(affinity_group_id, inst_cluster),
                                                                    affinity_group_id, iid)
                        now.discard(affinity_group_id)
                    else:
                        if iid not in targets.get(affinity_group_id, {iid}):
                            await self.ovirt.add_affinity_member(cluster_id, affinity_group_id, iid)
                            logger.info(f"[{group.name}] VM {iid} added to affinity group {affinity_group_id}")
                        now.add(affinity_group_id)
                except sdk.Error as e:
                    logger.warning(f"[{group.name}] VM {iid} and affinity group {affinity_group_id}: {e}")
            if now != have:
                async with get_db() as db:
                    await affinity_crud.set_instance_groups(db, iid, now)

        if setting.get("rule"):
            await self._remove_strangers(group, cluster_id, targets)

    async def _remove_strangers(self, group, cluster_id, targets: dict[str, set[str]]) -> None:
        """The affinity group of the service has the VMs of the group only (a detached VM leaves it)"""
        async with get_db() as db:
            # read after the members: a VM is put in the affinity group once its row exists
            ours = {str(i) for i in await affinity_crud.instance_ids(db, group.id)}
        for affinity_group_id, members in targets.items():
            for vm_id in sorted(members - ours):
                try:
                    await self.ovirt.remove_affinity_member(cluster_id, affinity_group_id, vm_id)
                    logger.info(f"[{group.name}] VM {vm_id} is not of the group, it left affinity group "
                                f"{affinity_group_id}")
                except sdk.Error as e:
                    logger.warning(f"[{group.name}] VM {vm_id} not taken out of affinity group "
                                   f"{affinity_group_id}: {e}")

    async def remove_unused(self) -> int:
        """
        The affinity groups of the service no longer current, and those of deleted groups, are
        removed once no instance is in them. Returns how many were removed.
        """
        async with get_db() as db:
            rows = await affinity_crud.rows_to_remove(db)
            used = await affinity_crud.ids_in_use(db) if rows else set()
        removed = 0
        for row in rows:
            if row.affinity_group_id is not None:
                if str(row.affinity_group_id) in used:
                    continue
                try:
                    await self.ovirt.remove_affinity_group(row.cluster_id, row.affinity_group_id)
                except sdk.Error as e:
                    logger.warning(f"Affinity group {row.name or row.affinity_group_id} not removed yet: {e}")
                    continue
                logger.info(f"Affinity group {row.name or row.affinity_group_id} removed "
                            f"(group {row.autoscaling_group_id})")
                removed += 1
            async with get_db() as db:
                await affinity_crud.delete_row(db, row.id)
        return removed
