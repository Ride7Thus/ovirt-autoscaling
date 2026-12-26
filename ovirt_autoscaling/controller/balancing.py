"""
The members of the instances of groups in the load balancer pools of ovirt-provider-ovn.

The DB (instance_lb_member) holds the members the service created. Every change is made one
member at a time (POST / PUT / DELETE) and only to members tagged with the group, so pools
shared with other members are never disturbed. The work of one group runs under one lock:
the cycle's reconciliation never sees a member whose row is still being written.

  register:   a member of the instance in every pool of its group (before InService)
  drain:      admin_state_up false (no new connections; open ones go on), then the
              deregistration delay of the pool
  deregister: DELETE of the members and their rows
  reconcile:  every cycle: members of instances in service, of pools added later, of
              instances that are gone, of pools being removed; untracked members are deleted,
              missing ones created again, the operating status of each one stored
"""
import asyncio
import logging
from collections import defaultdict
from datetime import timedelta

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.db import lb_crud
from ovirt_autoscaling.db.crud import get_instances_by_group
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.lb import TAG, ProviderError, group_tag, instance_tag

logger = logging.getLogger(__name__)

# Instances that take connections: in service, and during their termination notice
REGISTERED_STATES = (lifecycle.IN_SERVICE, lifecycle.TERMINATION_NOTICE)
ERROR = "ERROR"


class RegistrationPending(Exception):
    """The instance cannot be registered yet: its VM has no port with an address in the subnet"""


class Balancer:
    def __init__(self, client, ovirt, clock):
        """ovirt and clock: callables answering the controller's current ones (tests replace them)"""
        self.client = client
        self._ovirt = ovirt
        self._clock = clock
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._warned: set[str] = set()

    @property
    def configured(self) -> bool:
        return self.client.configured

    async def close(self):
        await self.client.close()

    def _warn_once(self, key: str, message: str):
        if key not in self._warned:
            self._warned.add(key)
            logger.warning(message)

    def forget(self, group_id: str):
        self._locks.pop(str(group_id), None)

    # ------------------------------------------------------------------
    # Members of one instance
    # ------------------------------------------------------------------

    async def _ports(self, vm_id) -> list[dict]:
        nic_ids = await self._ovirt().get_vm_nic_ids(str(vm_id))
        ports = await asyncio.gather(*(self.client.ports_of_device(nic_id) for nic_id in nic_ids))
        return [port for found in ports for port in found]

    @staticmethod
    def _address(ports: list[dict], subnet_id) -> str:
        for port in ports:
            for ip in port.get("fixed_ips") or []:
                if ip.get("ip_address") and (subnet_id is None or ip.get("subnet_id") == str(subnet_id)):
                    return ip["ip_address"]
        where = f"subnet {subnet_id}" if subnet_id else "any subnet"
        raise RegistrationPending(f"the VM has no port with an address in {where}")

    async def _create(self, attachment, vm_id, name: str, ports: list[dict]):
        address = self._address(ports, attachment.subnet_id)
        member = await self.client.create_member(
            attachment.pool_id, address=address, protocol_port=attachment.protocol_port,
            subnet_id=attachment.subnet_id, name=name,
            tags=[TAG, group_tag(attachment.autoscaling_group_id), instance_tag(vm_id)],
        )
        try:
            async with get_db() as db:
                await lb_crud.add_member(
                    db, attachment_id=attachment.id, autoscaling_group_id=attachment.autoscaling_group_id,
                    instance_id=vm_id, pool_id=attachment.pool_id, member_id=member["id"], address=address,
                    protocol_port=attachment.protocol_port, subnet_id=attachment.subnet_id,
                    state=lb_crud.MEMBER_IN_SERVICE, operating_status=member.get("operating_status"),
                )
        except Exception:
            # no untracked member is left behind (the reconciliation would delete it as well)
            try:
                await self.client.delete_member(attachment.pool_id, member["id"])
            except ProviderError as e:
                logger.warning(f"[lb] Could not delete member {member['id']} without a row: {e}")
            raise
        logger.info(f"[lb] {name} registered in pool {attachment.pool_id} as {address}:{attachment.protocol_port}")

    async def register(self, group_id, vm_id, name: str) -> int:
        """
        A member of the instance in every pool of its group it is not a member of yet; raises
        RegistrationPending or ProviderError. Returns how many members were created.
        """
        gid = str(group_id)
        async with self._locks[gid]:
            async with get_db() as db:
                attachments = [a for a in await lb_crud.list_attachments(db, gid) if a.state == lb_crud.ADDED]
                existing = {str(m.attachment_id) for m in await lb_crud.members_of_instance(db, vm_id)}
            missing = [a for a in attachments if str(a.id) not in existing]
            if not missing:
                return 0
            if not self.configured:
                raise ProviderError("The load balancers are not configured ([LOAD_BALANCING])")
            ports = await self._ports(vm_id)
            for attachment in missing:
                await self._create(attachment, vm_id, name, ports)
            return len(missing)

    async def _drain_members(self, members, delays: dict[str, int]) -> bool:
        """
        The members take no new connections (admin_state_up false) until the deregistration
        delay of their pool is over; True once all of them are drained
        """
        now = self._clock()
        done = True
        for member in members:
            if member.state == lb_crud.MEMBER_IN_SERVICE:
                if member.member_id is not None and self.configured:
                    try:
                        await self.client.update_member(member.pool_id, member.member_id, admin_state_up=False)
                    except ProviderError as e:
                        if not e.not_found:
                            logger.warning(f"[lb] Could not drain member {member.member_id}: {e}")
                            done = False
                            continue
                delay = delays.get(str(member.attachment_id), 0)
                async with get_db() as db:
                    await lb_crud.update_member(db, member.id, state=lb_crud.MEMBER_DRAINING,
                                                drain_until=now + timedelta(seconds=delay))
                if delay > 0:
                    done = False
            elif member.drain_until is not None and member.drain_until > now:
                done = False
        return done

    async def _deregister_members(self, members) -> bool:
        """Delete the members and their rows; False when one of them could not be deleted"""
        done = True
        for member in members:
            if member.member_id is not None and self.configured:
                try:
                    await self.client.delete_member(member.pool_id, member.member_id)
                except ProviderError as e:
                    logger.warning(f"[lb] Could not delete member {member.member_id}: {e}")
                    done = False
                    continue
            elif member.member_id is not None:
                self._warn_once("unconfigured", "[lb] The load balancers are not configured: rows of members are "
                                                "removed without deleting the members")
            async with get_db() as db:
                await lb_crud.delete_member(db, member.id)
        return done

    async def _delays(self, group_id) -> dict[str, int]:
        async with get_db() as db:
            return {str(a.id): a.deregistration_delay for a in await lb_crud.list_attachments(db, group_id)}

    async def drain(self, group_id, vm_id) -> bool:
        """Drain the members of the instance; True once they are drained (or it has none)"""
        async with self._locks[str(group_id)]:
            async with get_db() as db:
                members = await lb_crud.members_of_instance(db, vm_id)
            if not members:
                return True
            return await self._drain_members(members, await self._delays(group_id))

    async def deregister(self, group_id, vm_id) -> bool:
        """Delete the members of the instance; True once it has none"""
        async with self._locks[str(group_id)]:
            async with get_db() as db:
                members = await lb_crud.members_of_instance(db, vm_id)
            return await self._deregister_members(members)

    async def has_members(self, vm_id) -> bool:
        async with get_db() as db:
            return bool(await lb_crud.members_of_instance(db, vm_id))

    async def member_errors(self, group_id) -> dict[str, list[str]]:
        """VM id -> the pools its members in service fail the health monitor of (operating_status ERROR)"""
        async with get_db() as db:
            members = await lb_crud.members_of_group(db, group_id)
        errors: dict[str, list[str]] = {}
        for member in members:
            if member.state == lb_crud.MEMBER_IN_SERVICE and member.operating_status == ERROR:
                errors.setdefault(str(member.instance_id), []).append(str(member.pool_id))
        return errors

    async def check_monitors(self, group_id, group_name: str):
        """The lb health check needs a health monitor on the pool: warned once per pool"""
        if not self.configured:
            return
        async with get_db() as db:
            pools = {str(a.pool_id) for a in await lb_crud.list_attachments(db, group_id)}
        for pool_id in pools:
            if f"monitor:{pool_id}" in self._warned:
                continue
            try:
                pool = await self.client.get_pool(pool_id)
            except ProviderError:
                continue
            if not pool.get("healthmonitor_id"):
                self._warn_once(f"monitor:{pool_id}", f"[{group_name}] Pool {pool_id} has no health monitor: the "
                                                      f"lb health check only sees the VMs")
            else:
                self._warned.add(f"monitor:{pool_id}")

    # ------------------------------------------------------------------
    # Every cycle
    # ------------------------------------------------------------------

    async def reconcile(self, group_id, group_name: str):
        gid = str(group_id)
        async with self._locks[gid]:
            async with get_db() as db:
                attachments = await lb_crud.list_attachments(db, gid)
                members = await lb_crud.members_of_group(db, gid)
                if not attachments and not members:
                    return
                instances = {str(i.instance_id): i for i in await get_instances_by_group(db, gid)}
            if not self.configured:
                self._warn_once("unconfigured", f"[{group_name}] The group uses load balancer pools, but "
                                                f"[LOAD_BALANCING] is not configured")
                return
            delays = {str(a.id): a.deregistration_delay for a in attachments}

            # members of instances that are gone
            gone = [m for m in members if str(m.instance_id) not in instances]
            if gone:
                logger.info(f"[{group_name}] Deleting {len(gone)} member(s) of instances that are gone")
                await self._deregister_members(gone)
                members = [m for m in members if str(m.instance_id) in instances]

            # pools being removed: drain, delete the members, then the attachment
            for attachment in [a for a in attachments if a.state == lb_crud.REMOVING]:
                of_pool = [m for m in members if m.attachment_id == attachment.id]
                if await self._drain_members(of_pool, delays) and await self._deregister_members(of_pool):
                    async with get_db() as db:
                        await lb_crud.delete_attachment(db, attachment.id)
                    logger.info(f"[{group_name}] Pool {attachment.pool_id} (port {attachment.protocol_port}) "
                                f"removed from the group")
                members = [m for m in members if m.attachment_id != attachment.id]
            added = [a for a in attachments if a.state == lb_crud.ADDED]

            await self._sync_pools(gid, group_name, added, members, instances)

            # instances that take connections are members of every pool
            tracked = {(str(m.attachment_id), str(m.instance_id)) for m in members}
            for vm_id, inst in instances.items():
                if inst.lifecycle_state not in REGISTERED_STATES or inst.status == lifecycle.FAILED_STATUS:
                    continue
                missing = [a for a in added if (str(a.id), vm_id) not in tracked]
                if not missing:
                    continue
                try:
                    ports = await self._ports(vm_id)
                    name = await self._ovirt().get_vm_name(vm_id) or vm_id
                    for attachment in missing:
                        await self._create(attachment, vm_id, name, ports)
                except (RegistrationPending, ProviderError) as e:
                    logger.warning(f"[{group_name}] Could not register VM {vm_id} in a pool: {e}")
                except Exception as e:
                    logger.warning(f"[{group_name}] Could not register VM {vm_id} in a pool: {e!r}")

    async def _sync_pools(self, gid: str, group_name: str, added, members, instances):
        """Octavia against the rows: untracked members are deleted, missing ones created again"""
        for pool_id in sorted({str(a.pool_id) for a in added}):
            try:
                listed = await self.client.list_members(pool_id, [TAG, group_tag(gid)])
            except ProviderError as e:
                if e.not_found:
                    self._warn_once(f"pool:{pool_id}", f"[{group_name}] Pool {pool_id} no longer exists: remove it "
                                                       f"from the group")
                else:
                    logger.warning(f"[{group_name}] Could not list the members of pool {pool_id}: {e}")
                continue
            self._warned.discard(f"pool:{pool_id}")
            rows = {str(m.member_id): m for m in members if str(m.pool_id) == pool_id and m.member_id is not None}
            seen = set()
            for found in listed:
                row = rows.get(found["id"])
                if row is None:
                    logger.warning(f"[{group_name}] Deleting untracked member {found['id']} of pool {pool_id}")
                    try:
                        await self.client.delete_member(pool_id, found["id"])
                    except ProviderError as e:
                        logger.warning(f"[{group_name}] Could not delete member {found['id']}: {e}")
                    continue
                seen.add(found["id"])
                status = found.get("operating_status")
                if status != row.operating_status:
                    async with get_db() as db:
                        await lb_crud.update_member(db, row.id, operating_status=status)
                    row.operating_status = status
            for member_id, row in rows.items():
                if member_id in seen or row.state != lb_crud.MEMBER_IN_SERVICE:
                    continue
                inst = instances.get(str(row.instance_id))
                if inst is None or inst.lifecycle_state not in REGISTERED_STATES:
                    continue
                logger.warning(f"[{group_name}] Member {member_id} of pool {pool_id} is gone, creating it again")
                try:
                    created = await self.client.create_member(
                        pool_id, address=row.address, protocol_port=row.protocol_port, subnet_id=row.subnet_id,
                        name=await self._ovirt().get_vm_name(str(row.instance_id)) or str(row.instance_id),
                        tags=[TAG, group_tag(gid), instance_tag(row.instance_id)],
                    )
                except ProviderError as e:
                    logger.warning(f"[{group_name}] Could not create member of pool {pool_id} again: {e}")
                    continue
                async with get_db() as db:
                    await lb_crud.update_member(db, row.id, member_id=created["id"],
                                                operating_status=created.get("operating_status"))
