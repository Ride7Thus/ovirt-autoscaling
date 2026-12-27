"""
The networks of autoscaling groups, like the subnets and security groups of AWS.

A group names NICs with a network and, on an external network of ovirt-provider-ovn, security
groups (network_interfaces). For each NIC the service keeps a vNIC profile of its own on that
network:

- named asg-<group>-<nic>, its description says it is managed by the service for the group;
- its custom property SecurityGroups holds the security groups: the engine gives them to the
  port of every vNIC on the profile when the VM starts or the vNIC is plugged
  (BaseNetworkProviderProxy); without the property the provider gives its default group;
- new VMs get it instead of the vNIC profile of the launch template version.

Security groups that change apply to the profile and, through the provider, to the ports of the
running VMs at once (the engine sets them again only at the next start). The network of a
profile in use cannot change in the engine: a new network gets a new profile, the VMs on the
former one are no longer current (an instance refresh replaces them) and the former profile
is removed once no VM uses it, like the profiles of a deleted group.
"""
import logging
from dataclasses import replace

import ovirtsdk4 as sdk

from ovirt_autoscaling.db import network_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.launch import LaunchSpec
from ovirt_autoscaling.lb import ProviderError
from ovirt_autoscaling.ovirt import VmNotFound

logger = logging.getLogger(__name__)

MAX_NAME = 256
MARKER = "managed by ovirt-autoscaling, group "


class NetworkError(Exception):
    """A vNIC profile of a group cannot be made or kept"""


def profile_name(group_name: str, group_id, nic: str) -> str:
    name = f"asg-{group_name}-{nic}"
    return name if len(name) <= MAX_NAME else f"asg-{group_id}-{nic}"


def owner(group_id) -> str:
    """The description of the vNIC profiles of a group"""
    return f"{MARKER}{group_id}"


def sg_ids(ids) -> list[str] | None:
    return None if ids is None else [str(i) for i in ids]


def sg_property(ids) -> str | None:
    return None if ids is None else ",".join(str(i) for i in ids)


def same_groups(a, b) -> bool:
    return (a is None) == (b is None) and sorted(a or []) == sorted(b or [])


def with_group_profiles(launch: LaunchSpec | None, mapping: dict | None) -> LaunchSpec | None:
    """The launch template version with the vNIC profiles of the group on its NICs"""
    if launch is None or not mapping:
        return launch
    assignments = [a for a in launch.vnic_profiles if a["nic"] not in mapping]
    assignments += [{"nic": nic, "vnic_profile_id": str(profile_id)} for nic, profile_id in sorted(mapping.items())]
    return replace(launch, vnic_profiles=tuple(assignments),
                   group_profiles=tuple((nic, str(profile_id)) for nic, profile_id in sorted(mapping.items())))


def networks_current(instance, mapping: dict | None) -> bool:
    """The instance was launched with the vNIC profiles the group launches with now"""
    have = {nic: str(profile_id) for nic, profile_id in (instance.vnic_profile_ids or {}).items()}
    return have == {nic: str(profile_id) for nic, profile_id in (mapping or {}).items()}


class GroupNetworks:
    """
    The vNIC profiles of the groups in the engine and the security groups of the ports of their
    VMs at ovirt-provider-ovn. ovirt and provider are callables (the controller replaces its
    clients in tests).
    """

    def __init__(self, ovirt, provider):
        self._ovirt = ovirt
        self._provider = provider
        self._warned: set[str] = set()

    @property
    def ovirt(self):
        return self._ovirt()

    @property
    def provider(self):
        return self._provider()

    async def reconcile(self, group) -> dict[str, str]:
        """
        The vNIC profiles of the NICs the group names exist as they should (made, renamed with
        the group, their security groups); returns NIC -> profile id. Raises NetworkError.
        """
        wanted = {i["nic"]: i for i in getattr(group, "network_interfaces", None) or []}
        async with get_db() as db:
            rows = await network_crud.group_profiles(db, group.id)
            current = {row.nic: row for row in rows if row.current}
            gone = [row.id for nic, row in current.items()
                    if nic not in wanted or str(row.network_id) != str(wanted[nic]["network_id"])]
            if gone:
                await network_crud.retire(db, gone)
                logger.info(f"[{group.name}] {len(gone)} vNIC profile(s) of a former network or NIC are no longer "
                            f"current: they are removed once no VM uses them")
            for row_id in gone:
                current = {nic: row for nic, row in current.items() if row.id != row_id}
            former = [row for row in rows if not row.current]
            for nic, interface in wanted.items():
                if nic in current:
                    continue
                # back on a former network: its profile, which the VMs still on it use, is current again
                again = next((row for row in reversed(former)
                              if row.nic == nic and str(row.network_id) == str(interface["network_id"])), None)
                if again is not None:
                    await network_crud.update_profile(db, again.id, current=True)
                    again.current = True
                    current[nic] = again
                    logger.info(f"[{group.name}] {nic} is back on network {interface['network_id']}: its former "
                                f"vNIC profile is current again")
                else:
                    current[nic] = await network_crud.add_profile(
                        db, group.id, nic, interface["network_id"], sg_ids(interface.get("security_group_ids")))

        mapping = {}
        for nic, row in current.items():
            mapping[nic] = await self._ensure_profile(group, row, wanted[nic])
        return mapping

    async def _ensure_profile(self, group, row, interface) -> str:
        name = profile_name(group.name, group.id, row.nic)
        description = owner(group.id)
        groups = sg_ids(interface.get("security_group_ids"))
        ctx = f"[{group.name}] vNIC profile {name}"
        try:
            profile = await self.ovirt.get_vnic_profile(row.vnic_profile_id) if row.vnic_profile_id else None
            if profile is None:
                profile = await self.ovirt.find_vnic_profile(row.network_id, name)
                if profile is not None and profile["description"] != description:
                    raise NetworkError(f"{ctx}: the network has a vNIC profile of this name that is not the "
                                       f"group's: rename it, or the group")
            if profile is None:
                external = await self.ovirt.network_external(row.network_id)
                try:
                    profile_id = await self.ovirt.add_vnic_profile(row.network_id, name, description,
                                                                   sg_property(groups), external)
                except sdk.Error:
                    # the request may have made it before it failed
                    found = await self.ovirt.find_vnic_profile(row.network_id, name)
                    if found is None or found["description"] != description:
                        raise
                    profile_id = found["id"]
                logger.info(f"{ctx} made on network {row.network_id}"
                            + (f" with security groups {', '.join(groups)}" if groups else ""))
                profile = {"id": profile_id, "name": name, "description": description,
                           "security_groups": sg_property(groups)}
            else:
                # a network filter on an external network keeps the VMs from starting (made by a
                # version before this one, or set by hand)
                no_filter = (profile.get("network_filter") is not None
                             and await self.ovirt.network_external(row.network_id))
                if no_filter or (profile["name"], profile["description"], profile["security_groups"]) != (
                        name, description, sg_property(groups)):
                    await self.ovirt.update_vnic_profile(profile["id"], name, description, sg_property(groups),
                                                         no_filter=no_filter)
                    logger.info(f"{ctx}: name, description, security groups"
                                + (" or network filter (removed: external network)" if no_filter else "")
                                + " set again")
        except sdk.Error as e:
            raise NetworkError(f"{ctx}: {e}") from e

        values = {}
        if str(row.vnic_profile_id or "") != str(profile["id"]):
            values["vnic_profile_id"] = profile["id"]
        if row.name != name:
            values["name"] = name
        if not same_groups(row.security_group_ids, groups):
            values["security_group_ids"] = groups
        if values:
            async with get_db() as db:
                await network_crud.update_profile(db, row.id, **values)
        return str(profile["id"])

    async def sync_ports(self, group, instances, force: bool = False) -> None:
        """
        The ports of the VMs on the current profiles of the group get its security groups, when
        they changed (force: check them all). A profile without security groups leaves the ports
        alone: the engine gives them the default of the provider at the next start.
        """
        async with get_db() as db:
            rows = [row for row in await network_crud.group_profiles(db, group.id)
                    if row.current and row.vnic_profile_id is not None and row.security_group_ids is not None]
        rows = [row for row in rows if force or not same_groups(row.ports_security_group_ids, row.security_group_ids)]
        if not rows:
            return
        client = self.provider
        if not client.configured:
            if str(group.id) not in self._warned:
                self._warned.add(str(group.id))
                logger.warning(f"[{group.name}] Security groups of running VMs are not changed: ovirt-provider-ovn "
                               f"is not configured ([LOAD_BALANCING]); they apply at the next start of the VMs")
            return
        self._warned.discard(str(group.id))
        for row in rows:
            wanted = sorted(row.security_group_ids)
            done = True
            for inst in instances:
                if str((inst.vnic_profile_ids or {}).get(row.nic)) != str(row.vnic_profile_id):
                    continue
                try:
                    changed = await self._sync_instance(inst, row.nic, wanted)
                except (VmNotFound, ProviderError, sdk.Error) as e:
                    logger.warning(f"[{group.name}] Security groups of {row.nic} of VM {inst.instance_id} not set: {e}")
                    done = False
                    continue
                if changed:
                    logger.info(f"[{group.name}] Security groups of {row.nic} of VM {inst.instance_id}: "
                                f"{', '.join(wanted)}")
            if done and not same_groups(row.ports_security_group_ids, row.security_group_ids):
                async with get_db() as db:
                    await network_crud.update_profile(db, row.id, ports_security_group_ids=row.security_group_ids)

    async def _sync_instance(self, inst, nic: str, wanted: list[str]) -> int:
        nics = await self.ovirt.get_vm_nics(str(inst.instance_id))
        vnic_id = nics.get(nic)
        if vnic_id is None:
            return 0
        changed = 0
        for port in await self.provider.ports_of_device(vnic_id):
            if sorted(port.get("security_groups") or []) != wanted:
                await self.provider.set_port_security_groups(port["id"], wanted)
                changed += 1
        return changed

    async def remove_unused(self) -> int:
        """
        Profiles no longer current, and those of deleted groups, are removed once no VM of a
        group uses them (a detached VM still may: the engine refuses, they are tried again).
        Returns how many were removed.
        """
        async with get_db() as db:
            rows = await network_crud.profiles_to_remove(db)
            if not rows:
                return 0
            current = await network_crud.current_profile_ids(db)
            used = await network_crud.profile_ids_in_use(db) | current
        removed = 0
        for row in rows:
            profile_id = str(row.vnic_profile_id) if row.vnic_profile_id else None
            if profile_id in current and not row.current:
                # a second row of a current profile (a group back on a former network, by a
                # version before this one): only the row goes
                async with get_db() as db:
                    await network_crud.delete_profile(db, row.id)
                continue
            if profile_id in used:
                continue
            if profile_id is not None:
                try:
                    await self.ovirt.remove_vnic_profile(profile_id)
                except sdk.Error as e:
                    logger.info(f"vNIC profile {row.name or profile_id} not removed yet (a VM may still use it): {e}")
                    continue
                logger.info(f"vNIC profile {row.name or profile_id} removed (group {row.autoscaling_group_id})")
                removed += 1
            async with get_db() as db:
                await network_crud.delete_profile(db, row.id)
        return removed
