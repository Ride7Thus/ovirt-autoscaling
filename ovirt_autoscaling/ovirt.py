import asyncio
import functools
import logging
import threading
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import ovirtsdk4 as sdk
import ovirtsdk4.types as types

from ovirt_autoscaling import config, telemetry
from ovirt_autoscaling.launch import TEMPLATE_INIT_FIELDS, LaunchSpec

logger = logging.getLogger(__name__)

TRANSITIONAL_STATES = {
    'wait_for_launch',
    'powering_up',
    'reboot_in_progress',
    'migrating',
    'saving_state',
    'restoring_state',
    'image_locked'
}
STARTABLE_STATES = {'down', 'paused', 'suspended'}
# The custom property of vNIC profiles the engine gives the ports of external networks as their
# security groups (BaseNetworkProviderProxy): comma separated ids
SECURITY_GROUPS_PROPERTY = "SecurityGroups"
BROKEN_STATES = {'unknown', 'unassigned'}


class VmNotFound(Exception):
    """The VM no longer exists in oVirt"""


class NoSuitableHost(Exception):
    """
    The engine found no host to start the VM on. affinity: a hard rule of an affinity group took
    hosts out, so another VM in the same affinity groups would find none either.
    """

    def __init__(self, reason: str, affinity: bool):
        super().__init__(reason)
        self.affinity = affinity


# SCHEDULING_ALL_HOSTS_FILTERED_OUT and SCHEDULING_NO_HOSTS of the engine; a fault has no code,
# its text is all that tells this refusal from others
NO_HOSTS = "There are no hosts to use"
NO_HOST_MESSAGES = ("no host that satisfies current scheduling constraints", NO_HOSTS)
# The policy unit of the scheduler that applies the hard rules of affinity groups
AFFINITY_FILTER = "VmAffinityGroups"


def no_suitable_host(e: Exception) -> NoSuitableHost | None:
    """What the refusal of a start says when it is the scheduler's, else None"""
    if not isinstance(e, sdk.Error) or not any(message in str(e) for message in NO_HOST_MESSAGES):
        return None
    detail = getattr(getattr(e, "fault", None), "detail", None) or str(e)
    return NoSuitableHost(detail.strip().removeprefix("[").removesuffix("]"), AFFINITY_FILTER in str(e) + detail)


@dataclass(frozen=True)
class OwnDisks:
    """
    The disks that go with a VM when it is deleted: the ones it was created with (the clones of
    the template disks), like DeleteOnTermination in AWS. Every other disk (attached later by
    hand or by a CSI driver) is detached first and stays in oVirt.

    `ids`: the disk ids recorded when the VM was created. None for a VM created before they
    were recorded: then a disk goes with it only when it is named like a disk of `template_id`
    (the engine gives a clone the name of its template disk), is the only one of the VM with that
    name and is an image disk that is not shareable. Without either nothing goes with the VM.
    """
    ids: frozenset[str] | None = None
    template_id: str | None = None


def vm_status(vm) -> str:
    return str(vm.status).lower() if vm is not None and vm.status is not None else ''


def _disk_list(disks: list[tuple[str, str]]) -> str:
    return ", ".join(f"{name} ({disk_id})" for disk_id, name in disks)


def _template_named_disks(system, template_id: str | None, disks: dict) -> set[str]:
    """
    The disks of a VM created before its disk ids were recorded that go with it (OwnDisks): the
    ones named like a disk of its template, alone with that name, image disks and not shareable
    """
    if not template_id:
        return set()
    try:
        attachments = system.templates_service().template_service(str(template_id)) \
            .disk_attachments_service().list() or []
    except sdk.NotFoundError:
        return set()
    names = {system.disks_service().disk_service(str(a.disk.id)).get().name for a in attachments}
    names.discard(None)
    counts = Counter(disk.name for disk in disks.values())
    return {
        disk_id for disk_id, disk in disks.items()
        if disk.name in names and counts[disk.name] == 1 and not disk.shareable
        and disk.storage_type == types.DiskStorageType.IMAGE
    }


def _is_transport_error(e: Exception) -> bool:
    """SDK errors without an HTTP status come from the connection itself (dead socket, SSO, ...)"""
    if isinstance(e, sdk.NotFoundError):
        return False
    return isinstance(e, sdk.Error) and getattr(e, 'code', None) is None


def is_outage(e: BaseException) -> bool:
    """
    The engine did not answer, or not as the engine (it restarts: the 502..504 of Apache, the HTML
    404 of a server still starting): the request says nothing about the VM and can be repeated
    """
    return isinstance(e, sdk.Error) and (_is_transport_error(e) or getattr(e, 'code', None) in (502, 503, 504))


class OVirtClient:
    """
    Asynchronous oVirt client: runs synchronous SDK calls in its own small thread pool.

    Every pool thread keeps one SDK connection (the SDK renews the SSO token on 401),
    so we don't log in to SSO on every request, and one slow request does not block
    the others. Requests time out after OVIRT_REQUEST_TIMEOUT. It does not touch the database.
    """

    def __init__(self):
        self._local = threading.local()
        self._connections: set = set()
        self._conn_lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = None
        # oVirt VM id -> VM name. VMs are never renamed, so entries stay valid until the VM is removed
        self._names: dict[str, str] = {}
        self._template_specs: dict[str, dict] = {}
        # oVirt VM id -> why its last destroy_vm or delete_own_disks failed, for the caller to report (it pops it)
        self.delete_errors: dict[str, str] = {}
        # oVirt VM id -> its own disks as found by destroy_vm, when they were not recorded (OwnDisks.ids None)
        self._own_found: dict[str, frozenset[str]] = {}

    # ---- connection ----

    def _connection(self) -> sdk.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sdk.Connection(
                url=config.OVIRT_URL,
                username=config.OVIRT_USERNAME,
                password=config.ovirt_password(),
                ca_file=config.OVIRT_CA_FILE,
                insecure=False,
                timeout=config.OVIRT_REQUEST_TIMEOUT
            )
            self._local.conn = conn
            with self._conn_lock:
                self._connections.add(conn)
        return conn

    def _reset_connection(self, conn):
        if getattr(self._local, "conn", None) is conn:
            self._local.conn = None
        with self._conn_lock:
            self._connections.discard(conn)
        try:
            conn.close(logout=False)
        except Exception:
            pass

    def close(self):
        with self._conn_lock:
            connections, self._connections = self._connections, set()
        for conn in connections:
            try:
                conn.close()
            except Exception as e:
                logger.debug(f"[ovirt] Error closing connection: {e}")
        if self._executor is not None:
            self._executor.shutdown(wait=False, cancel_futures=True)
            self._executor = None

    @staticmethod
    def _measured(fn, conn, *args):
        """An object that is gone is an answer, not an error of the engine"""
        with telemetry.request(telemetry.ENGINE, expected=lambda e: isinstance(e, sdk.NotFoundError)):
            return fn(conn, *args)

    def _call(self, fn, *args, retry: bool = True):
        conn = self._connection()
        try:
            return self._measured(fn, conn, *args)
        except Exception as e:
            if not _is_transport_error(e):
                raise
            self._reset_connection(conn)
            if not retry:
                raise
            logger.warning(f"[ovirt] Connection error, reconnecting: {e}")
            return self._measured(fn, self._connection(), *args)

    async def _run(self, fn, *args, retry: bool = True):
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=config.OVIRT_CONNECTIONS, thread_name_prefix="ovirt")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, functools.partial(self._call, fn, *args, retry=retry))

    @staticmethod
    def _vm_service(conn, ovirt_id: str):
        return conn.system_service().vms_service().vm_service(str(ovirt_id))

    # ---- names cache ----

    def remember_name(self, ovirt_id: str, name: str):
        self._names[str(ovirt_id)] = name

    def forget(self, ovirt_id: str):
        self._names.pop(str(ovirt_id), None)

    async def get_vm_name(self, ovirt_id: str) -> str | None:
        """VM name (= libvirt domain = hostname); cached, so normally no API call is made"""
        ovirt_id = str(ovirt_id)
        name = self._names.get(ovirt_id)
        if name:
            return name
        vm = await self.get_vm(ovirt_id)
        if vm is None:
            return None
        self._names[ovirt_id] = vm.name
        return vm.name

    # ---- VMs ----

    async def get_vm(self, ovirt_id: str):
        """Returns the VM or None if it does not exist"""
        try:
            return await self._run(lambda conn: self._vm_service(conn, ovirt_id).get())
        except sdk.NotFoundError:
            return None

    async def find_vm_by_name(self, name: str):
        vms = await self._run(
            lambda conn: conn.system_service().vms_service().list(search=f"name={name}")
        )
        for vm in vms or []:
            if vm.name == name:
                return vm
        return None

    async def create_vm(self, name: str, launch: LaunchSpec, initialization: dict | None = None):
        """
        Create a VM from the template of a launch template version. Returns the SDK Vm object.

        The disks are cloned with the format and allocation of the template disks. What can only
        be done once the VM exists is done by prepare_vm.
        """
        cluster_id = launch.cluster_id or (await self.get_template_specs(launch.template_id))["cluster_id"]
        spec = vm_spec(name, launch, cluster_id, initialization)

        def _add(conn):
            return conn.system_service().vms_service().add(spec, clone=True)

        try:
            # Not retried blindly: the first request may have created the VM
            vm = await self._run(_add, retry=False)
        except Exception as e:
            existing = await self.find_vm_by_name(name)
            if existing is None:
                raise
            logger.warning(f"[ovirt:{name}] Create request failed ({e}), but the VM exists - using it")
            vm = existing

        self.remember_name(vm.id, vm.name)
        return vm

    async def get_vm_disk_ids(self, ovirt_id: str) -> list[str]:
        """The ids of the disks attached to the VM (right after create_vm: the clones of the template disks)"""
        attachments = await self._run(
            lambda conn: self._vm_service(conn, ovirt_id).disk_attachments_service().list()
        )
        return sorted(str(a.disk.id) for a in attachments or [])

    def _detach_foreign_disks_sync(self, conn, ovirt_id: str, own: OwnDisks, detached: list):
        """Detach the disks that do not go with the VM (OwnDisks), adding [(disk id, name)] to `detached`"""
        system = conn.system_service()
        attachments_service = self._vm_service(conn, ovirt_id).disk_attachments_service()
        attachments = attachments_service.list() or []
        disks = {str(a.disk.id): system.disks_service().disk_service(str(a.disk.id)).get() for a in attachments}
        own_ids = own.ids
        if own_ids is None:
            own_ids = self._own_found[ovirt_id] = frozenset(_template_named_disks(system, own.template_id, disks))
        for attachment in attachments:
            disk_id = str(attachment.disk.id)
            if disk_id in own_ids:
                continue
            attachments_service.attachment_service(attachment.id).remove(detach_only=True)
            disk = disks[disk_id]
            detached.append((disk_id, disk.name or disk.alias or ""))

    def _prepare_sync(self, conn, ovirt_id: str, launch: LaunchSpec, initialization: dict | None):
        """Returns the id of the boot disk when it was grown (it is locked a while), else None"""
        vm_service = self._vm_service(conn, ovirt_id)
        vm = vm_service.get()
        if vm_status(vm) != "down":
            return None  # started before: prepared already
        system = conn.system_service()

        if launch.vnic_profiles:
            nics_service = vm_service.nics_service()
            nics = {nic.name: nic for nic in nics_service.list()}
            for assignment in launch.vnic_profiles:
                profile_id = str(assignment["vnic_profile_id"])
                nic = nics.get(assignment["nic"])
                if nic is None:
                    nics_service.add(types.Nic(name=assignment["nic"], vnic_profile=types.VnicProfile(id=profile_id),
                                               interface=types.NicInterface.VIRTIO))
                elif nic.vnic_profile is None or nic.vnic_profile.id != profile_id:
                    nics_service.nic_service(nic.id).update(types.Nic(vnic_profile=types.VnicProfile(id=profile_id)))

        placement = launch.placement or {}
        affinity_groups = [*(placement.get("affinity_group_ids") or []), *launch.group_affinity]
        if affinity_groups:
            groups_service = system.clusters_service().cluster_service(vm.cluster.id).affinity_groups_service()
            for group_id in dict.fromkeys(str(group_id) for group_id in affinity_groups):
                _add_member(groups_service.group_service(group_id).vms_service(), ovirt_id)
        for label_id in placement.get("affinity_label_ids") or []:
            _add_member(system.affinity_labels_service().label_service(str(label_id)).vms_service(), ovirt_id)

        if initialization is not None:
            vm_service.update(types.Vm(initialization=sdk_initialization(initialization)))

        if launch.disk_size_gb:
            size = launch.disk_size_gb * 1024 ** 3
            attachments_service = vm_service.disk_attachments_service()
            attachments = attachments_service.list()
            boot = next((a for a in attachments if a.bootable), attachments[0] if attachments else None)
            if boot is None:
                raise RuntimeError("The VM has no disk to grow to disk_size_gb")
            disk = system.disks_service().disk_service(boot.disk.id).get()
            if (disk.provisioned_size or 0) < size:
                attachments_service.attachment_service(boot.id).update(
                    types.DiskAttachment(disk=types.Disk(provisioned_size=size))
                )
                return boot.disk.id
        return None

    async def prepare_vm(self, ovirt_id: str, launch: LaunchSpec, initialization: dict | None, ctx: str):
        """
        Before the first start: vNIC profiles, affinity groups and labels, the initialization
        again when it needs the VM id, and the boot disk grown to disk_size_gb (waited for).
        Every step is skipped when it is done already, so it may run again after a restart.
        """
        grown = await self._run(self._prepare_sync, str(ovirt_id), launch, initialization)
        if grown is None:
            return
        logger.info(f"{ctx} Boot disk grown to {launch.disk_size_gb} GiB, waiting for it")
        elapsed = 0
        while elapsed < config.OVIRT_VM_READY_TIMEOUT:
            disk = await self._run(lambda conn: conn.system_service().disks_service().disk_service(grown).get())
            if disk.status == types.DiskStatus.OK:
                return
            await asyncio.sleep(config.OVIRT_VM_READY_INTERVAL)
            elapsed += config.OVIRT_VM_READY_INTERVAL
        raise RuntimeError(f"The boot disk was not ready {config.OVIRT_VM_READY_TIMEOUT}s after growing it")

    async def wait_until_created(self, ovirt_id: str, ctx: str) -> bool:
        """Wait until a freshly created VM leaves image_locked. False if it ends up broken"""
        elapsed = 0
        while elapsed < config.OVIRT_VM_READY_TIMEOUT:
            vm = await self.get_vm(ovirt_id)
            if vm is None:
                raise VmNotFound(ovirt_id)
            status = vm_status(vm)
            if status in BROKEN_STATES:
                logger.error(f"{ctx} VM in error state: {status}")
                return False
            if status and status != 'image_locked':
                logger.info(f"{ctx} VM ready (status={status})")
                return True
            logger.debug(f"{ctx} Status: {status}, waiting...")
            await asyncio.sleep(config.OVIRT_VM_READY_INTERVAL)
            elapsed += config.OVIRT_VM_READY_INTERVAL

        logger.error(f"{ctx} VM did not become ready in {config.OVIRT_VM_READY_TIMEOUT}s")
        return False

    async def start_vm(self, ovirt_id: str, ctx: str) -> bool:
        """
        Bring the VM to 'up'. True when it is up; False when it is not yet: it may still be
        starting (a slow guest), or it could not be started, which is logged here. Raises
        NoSuitableHost when the engine has no host for it now.
        """
        vm = await self.get_vm(ovirt_id)
        if vm is None:
            raise VmNotFound(ovirt_id)
        status = vm_status(vm)

        if status in TRANSITIONAL_STATES:
            logger.info(f"{ctx} In transitional state '{status}', waiting...")
            for _ in range(20):
                await asyncio.sleep(2)
                vm = await self.get_vm(ovirt_id)
                if vm is None:
                    raise VmNotFound(ovirt_id)
                status = vm_status(vm)
                if status not in TRANSITIONAL_STATES:
                    break

        if status == 'up':
            logger.info(f"{ctx} VM is up")
            return True

        if status in TRANSITIONAL_STATES:
            logger.info(f"{ctx} Still in state '{status}'")
            return False

        if status not in STARTABLE_STATES:
            logger.warning(f"{ctx} In non-startable state '{status}'")
            return False

        try:
            await self._run(lambda conn: self._vm_service(conn, ovirt_id).start())
        except Exception as e:
            refused = no_suitable_host(e)
            if refused is not None:
                raise refused from e
            logger.error(f"{ctx} Error starting VM: {e}")
            return False

        for _ in range(10):
            await asyncio.sleep(2)
            try:
                vm = await self.get_vm(ovirt_id)
            except Exception:
                continue
            status = vm_status(vm)
            if status == 'up':
                logger.info(f"{ctx} Started successfully")
                return True

        if status in TRANSITIONAL_STATES:
            logger.info(f"{ctx} Starting, in state '{status}'")
        else:
            logger.error(f"{ctx} Did not reach 'up' state, it is '{status}'")
        return False

    async def _wait_for_status(self, ovirt_id: str, wanted: str, attempts: int) -> bool | None:
        """True when the VM reaches `wanted`, None when it disappeared, False on timeout"""
        for _ in range(attempts):
            await asyncio.sleep(2)
            vm = await self.get_vm(ovirt_id)
            if vm is None:
                return None
            if vm_status(vm) == wanted:
                return True
        return False

    async def destroy_vm(self, ovirt_id: str, ctx: str, own: OwnDisks | None = None,
                         detached: list | None = None) -> bool:
        """
        Graceful shutdown -> force stop -> the disks that are not `own` detached -> remove with
        the own disks. Returns True when the VM no longer exists in oVirt. When a disk cannot be
        detached (or the disks cannot be read) the VM stays: False, the caller retries, and
        delete_errors[ovirt_id] says why. The detached disks [(id, name)] are added to `detached`.
        The own disks can outlive the VM: delete_own_disks comes next.
        """
        self.delete_errors.pop(ovirt_id, None)

        def failed(message: str) -> bool:
            logger.error(f"{ctx} {message}")
            self.delete_errors[ovirt_id] = message
            return False

        try:
            vm = await self.get_vm(ovirt_id)
        except Exception as e:
            return failed(f"Error fetching VM: {e}")

        if vm is None:
            logger.warning(f"{ctx} VM not found in oVirt (already deleted)")
            self.forget(ovirt_id)
            return True

        # A VM that is still being created (disk image locked) can be neither stopped nor removed
        elapsed = 0
        while vm_status(vm) == "image_locked" and elapsed < config.OVIRT_VM_READY_TIMEOUT:
            logger.info(f"{ctx} VM image is locked, waiting before deletion")
            await asyncio.sleep(config.OVIRT_VM_READY_INTERVAL)
            elapsed += config.OVIRT_VM_READY_INTERVAL
            try:
                vm = await self.get_vm(ovirt_id)
            except Exception as e:
                return failed(f"Error fetching VM: {e}")
            if vm is None:
                self.forget(ovirt_id)
                return True

        if vm_status(vm) != "down":
            logger.info(f"{ctx} VM status '{vm.status}', shutting down gracefully")
            retries = config.OVIRT_SHUTDOWN_RETRIES
            shutdown_completed = False

            for attempt in range(retries):
                try:
                    logger.info(f"{ctx} Shutdown attempt {attempt + 1}/{retries}")
                    await self._run(lambda conn: self._vm_service(conn, ovirt_id).shutdown())
                    reached = await self._wait_for_status(ovirt_id, "down", config.OVIRT_SHUTDOWN_TIMEOUT // 2)
                    if reached is None:
                        logger.info(f"{ctx} VM disappeared during shutdown")
                        self.forget(ovirt_id)
                        return True
                    if reached:
                        logger.info(f"{ctx} Shutdown completed on attempt {attempt + 1}")
                        shutdown_completed = True
                        break
                    if attempt < retries - 1:
                        logger.warning(f"{ctx} Did not shutdown in {config.OVIRT_SHUTDOWN_TIMEOUT}s, retrying...")
                        await asyncio.sleep(5)
                except Exception as e:
                    logger.error(f"{ctx} Error during shutdown attempt {attempt + 1}: {e}")
                    if attempt < retries - 1:
                        await asyncio.sleep(5)

            if not shutdown_completed:
                logger.warning(f"{ctx} Failed graceful shutdown after {retries} attempts, forcing stop")
                try:
                    await self._run(lambda conn: self._vm_service(conn, ovirt_id).stop())
                    reached = await self._wait_for_status(ovirt_id, "down", 15)
                    if reached is None:
                        logger.info(f"{ctx} VM disappeared during force stop")
                        self.forget(ovirt_id)
                        return True
                    if reached:
                        logger.warning(f"{ctx} Force stopped (expect alerts)")
                except Exception as e:
                    return failed(f"Failed to force stop: {e}")

        # removeDisks of the engine deletes every disk attached to the VM: the ones it was not
        # created with are detached first
        found = []
        try:
            await self._run(self._detach_foreign_disks_sync, ovirt_id, own or OwnDisks(), found)
        except sdk.NotFoundError:
            logger.warning(f"{ctx} VM not found in oVirt (already deleted)")
            self.forget(ovirt_id)
            return True
        except Exception as e:
            return failed(f"Could not detach the disks it was not created with, the VM stays: {e}")
        finally:
            if found:
                logger.info(f"{ctx} Detached the disks it was not created with, they stay in oVirt: "
                            f"{_disk_list(found)}")
                if detached is not None:
                    detached.extend(found)

        try:
            await self._run(lambda conn: self._vm_service(conn, ovirt_id).remove())
            logger.info(f"{ctx} Deleted from oVirt")
        except sdk.NotFoundError:
            logger.warning(f"{ctx} Already deleted from oVirt")
        except Exception as e:
            return failed(f"Failed to delete: {e}")

        self.forget(ovirt_id)
        return True

    @staticmethod
    def _disk_statuses_sync(conn, disk_ids) -> dict[str, types.DiskStatus]:
        """Disk id -> status of the ones that exist"""
        service = conn.system_service().disks_service()
        statuses = {}
        for disk_id in disk_ids:
            try:
                statuses[disk_id] = service.disk_service(disk_id).get().status
            except sdk.NotFoundError:
                pass
        return statuses

    async def delete_own_disks(self, ovirt_id: str, ctx: str, own: OwnDisks) -> bool:
        """
        Delete what is left of the own disks of a deleted VM. The engine deletes a VM also when it
        cannot delete a disk of it (the storage domain is not active): the disk stays, attached to
        nothing and marked illegal. Returns True when no such disk is left, else False with the
        reason in delete_errors[ovirt_id]; the caller retries. A disk the engine is still deleting
        is locked: waited for. One in another status was detached from the VM by hand: it stays.
        """
        ovirt_id = str(ovirt_id)
        self.delete_errors.pop(ovirt_id, None)
        left = own.ids if own.ids is not None else self._own_found.get(ovirt_id, frozenset())
        asked = set()
        elapsed = 0

        def failed(message: str) -> bool:
            logger.error(f"{ctx} {message}")
            self.delete_errors[ovirt_id] = message
            return False

        while True:
            try:
                statuses = await self._run(self._disk_statuses_sync, left)
            except Exception as e:
                return failed(f"Could not read the disks of the deleted VM: {e}")
            left = sorted(d for d, s in statuses.items() if s in (types.DiskStatus.ILLEGAL, types.DiskStatus.LOCKED))
            if not left:
                self._own_found.pop(ovirt_id, None)
                return True
            for disk_id in left:
                if statuses[disk_id] != types.DiskStatus.ILLEGAL:
                    continue
                if disk_id in asked:
                    return failed(f"The engine could not delete disk {disk_id} of the deleted VM")
                asked.add(disk_id)
                logger.warning(f"{ctx} The engine deleted the VM without its disk {disk_id}, deleting the disk")
                try:
                    await self._run(lambda conn: conn.system_service().disks_service().disk_service(disk_id).remove())
                except sdk.NotFoundError:
                    pass
                except Exception as e:
                    return failed(f"Could not delete disk {disk_id} of the deleted VM: {e}")
            if elapsed >= config.OVIRT_VM_READY_TIMEOUT:
                return failed(f"The engine is still deleting disks of the deleted VM: {', '.join(left)}")
            await asyncio.sleep(config.OVIRT_VM_READY_INTERVAL)
            elapsed += config.OVIRT_VM_READY_INTERVAL

    # ---- network ----

    def _get_vm_name_and_ip_sync(self, conn, ovirt_id: str):
        vm_service = self._vm_service(conn, ovirt_id)
        vm = vm_service.get()

        nics_service = vm_service.nics_service()
        for nic in nics_service.list():
            reported_devices_service = nics_service.nic_service(nic.id).reported_devices_service()
            try:
                reported_devices = reported_devices_service.list()
            except Exception:
                continue
            for dev in reported_devices:
                for ip_obj in getattr(dev, 'ips', None) or []:
                    version = str(getattr(ip_obj, 'version', '')).lower()
                    address = getattr(ip_obj, 'address', None)
                    if 'v4' in version and address:
                        return vm.name, address

        return vm.name, None

    async def get_vm_name_and_ip(self, ovirt_id: str):
        """(name, ipv4 or None); raises VmNotFound"""
        try:
            name, ip = await self._run(self._get_vm_name_and_ip_sync, str(ovirt_id))
        except sdk.NotFoundError:
            raise VmNotFound(ovirt_id)
        self.remember_name(ovirt_id, name)
        return name, ip

    async def get_vm_nic_ids(self, ovirt_id: str) -> list[str]:
        """The ids of the vNICs of the VM (the device_id of their ports at ovirt-provider-ovn); raises VmNotFound"""
        def read(conn):
            return [nic.id for nic in self._vm_service(conn, str(ovirt_id)).nics_service().list()]

        try:
            return await self._run(read)
        except sdk.NotFoundError:
            raise VmNotFound(ovirt_id)

    async def get_vm_nics(self, ovirt_id: str) -> dict[str, str]:
        """NIC name -> vNIC id of the VM; raises VmNotFound"""
        def read(conn):
            return {nic.name: nic.id for nic in self._vm_service(conn, str(ovirt_id)).nics_service().list()}

        try:
            return await self._run(read)
        except sdk.NotFoundError:
            raise VmNotFound(ovirt_id)

    # ---- networks and vNIC profiles (networks.py) ----

    async def network_info(self, network_id, cluster_id) -> dict | None:
        """
        name, external (on an external provider) and attached (to the cluster) of an engine
        network; None when it does not exist
        """
        def read(conn):
            system = conn.system_service()
            try:
                network = system.networks_service().network_service(str(network_id)).get()
            except sdk.NotFoundError:
                return None
            attached = any(n.id == network.id for n in
                           system.clusters_service().cluster_service(str(cluster_id)).networks_service().list())
            return {"id": network.id, "name": network.name, "external": network.external_provider is not None,
                    "attached": attached}

        return await self._run(read)

    async def template_nic_names(self, template_id) -> set[str]:
        def read(conn):
            template = conn.system_service().templates_service().template_service(str(template_id))
            return {nic.name for nic in template.nics_service().list()}

        return await self._run(read)

    @staticmethod
    def _profile_dict(profile) -> dict:
        properties = {p.name: p.value for p in profile.custom_properties or []}
        return {"id": profile.id, "name": profile.name, "description": profile.description or "",
                "network_id": profile.network.id if profile.network is not None else None,
                "security_groups": properties.get(SECURITY_GROUPS_PROPERTY),
                "network_filter": profile.network_filter.id if profile.network_filter is not None else None}

    async def get_vnic_profile(self, profile_id) -> dict | None:
        """id, name, description, network_id and the SecurityGroups property; None when it is gone"""
        def read(conn):
            try:
                return self._profile_dict(
                    conn.system_service().vnic_profiles_service().profile_service(str(profile_id)).get())
            except sdk.NotFoundError:
                return None

        return await self._run(read)

    async def find_vnic_profile(self, network_id, name: str) -> dict | None:
        """The vNIC profile of the network with the name (names are unique per network)"""
        def read(conn):
            network = conn.system_service().networks_service().network_service(str(network_id))
            for profile in network.vnic_profiles_service().list():
                if profile.name == name:
                    return self._profile_dict(profile)
            return None

        return await self._run(read)

    async def network_external(self, network_id) -> bool:
        """The network is on an external provider (ovirt-provider-ovn)"""
        def read(conn):
            network = conn.system_service().networks_service().network_service(str(network_id)).get()
            return network.external_provider is not None

        return await self._run(read)

    @staticmethod
    def _profile_type(name: str, description: str, security_groups: str | None, network_id=None,
                      no_filter: bool = False):
        # without the property the provider gives the port its default security group
        properties = ([types.CustomProperty(name=SECURITY_GROUPS_PROPERTY, value=security_groups)]
                      if security_groups is not None else [])
        # an empty <network_filter/> is "no network filter"; without it AddVnicProfile sets the
        # default one (vdsm-no-mac-spoofing), which libvirt refuses on an OVS port of an
        # external network: "filterref is not supported ... virtualport type openvswitch"
        return types.VnicProfile(name=name, description=description, custom_properties=properties,
                                 network=types.Network(id=str(network_id)) if network_id else None,
                                 network_filter=types.NetworkFilter() if no_filter else None)

    async def add_vnic_profile(self, network_id, name: str, description: str, security_groups: str | None,
                               external: bool) -> str:
        """On an external network without a network filter, like WebAdmin makes one"""
        def add(conn):
            profile = self._profile_type(name, description, security_groups, network_id, no_filter=external)
            return conn.system_service().vnic_profiles_service().add(profile).id

        # not retried blindly: the first request may have made it (the caller finds it by name)
        return await self._run(add, retry=False)

    async def update_vnic_profile(self, profile_id, name: str, description: str, security_groups: str | None,
                                  no_filter: bool = False):
        """
        The engine lets a profile in use change its name, description, custom properties and
        network filter (no_filter: remove it; else it stays)
        """
        def update(conn):
            service = conn.system_service().vnic_profiles_service().profile_service(str(profile_id))
            service.update(self._profile_type(name, description, security_groups, no_filter=no_filter))

        await self._run(update)

    async def remove_vnic_profile(self, profile_id) -> None:
        """Gone already is fine; a profile VMs still use is refused (sdk.Error)"""
        def remove(conn):
            try:
                conn.system_service().vnic_profiles_service().profile_service(str(profile_id)).remove()
            except sdk.NotFoundError:
                pass

        await self._run(remove)

    # ---- affinity groups (affinity.py) ----

    @staticmethod
    def _affinity_service(conn, cluster_id, affinity_group_id):
        cluster = conn.system_service().clusters_service().cluster_service(str(cluster_id))
        return cluster.affinity_groups_service().group_service(str(affinity_group_id))

    @staticmethod
    def _affinity_dict(group, cluster_id) -> dict:
        rule = group.vms_rule
        enabled = rule is not None and bool(rule.enabled)
        return {"id": group.id, "name": group.name, "description": group.description or "",
                "cluster_id": str(cluster_id),
                # the rule between its VMs: True on one host, False on different ones, None without a rule
                "positive": bool(rule.positive) if enabled else None,
                "enforcing": enabled and bool(rule.enforcing)}

    async def get_affinity_group(self, cluster_id, affinity_group_id, members: bool = True) -> dict | None:
        """
        id, name, description, cluster_id, positive, enforcing and members (VM ids) of an
        affinity group of the cluster; None when the cluster has no such group
        """
        def read(conn):
            service = self._affinity_service(conn, cluster_id, affinity_group_id)
            try:
                found = self._affinity_dict(service.get(), cluster_id)
                if members:
                    found["members"] = {vm.id for vm in service.vms_service().list()}
                return found
            except sdk.NotFoundError:
                return None

        return await self._run(read)

    async def find_affinity_group(self, name: str) -> dict | None:
        """The affinity group with the name: names are unique in the whole engine, lists are per cluster"""
        def read(conn):
            clusters = conn.system_service().clusters_service()
            for cluster in clusters.list():
                for group in clusters.cluster_service(cluster.id).affinity_groups_service().list():
                    if group.name == name:
                        return self._affinity_dict(group, cluster.id)
            return None

        return await self._run(read)

    @staticmethod
    def _affinity_type(name: str, description: str, positive: bool, enforcing: bool, **values):
        return types.AffinityGroup(name=name, description=description, vms_rule=types.AffinityRule(
            enabled=True, positive=positive, enforcing=enforcing), **values)

    async def add_affinity_group(self, cluster_id, name: str, description: str, positive: bool,
                                 enforcing: bool) -> str:
        def add(conn):
            groups = conn.system_service().clusters_service().cluster_service(str(cluster_id)).affinity_groups_service()
            return groups.add(self._affinity_type(name, description, positive, enforcing,
                                                  hosts_rule=types.AffinityRule(enabled=False))).id

        # not retried blindly: the first request may have made it (the caller finds it by name)
        return await self._run(add, retry=False)

    async def update_affinity_group(self, cluster_id, affinity_group_id, name: str, description: str, positive: bool,
                                    enforcing: bool) -> None:
        """Its members, labels and the rule of its hosts stay"""
        await self._run(lambda conn: self._affinity_service(conn, cluster_id, affinity_group_id).update(
            self._affinity_type(name, description, positive, enforcing)))

    async def remove_affinity_group(self, cluster_id, affinity_group_id) -> None:
        """With its members in it, gone already is fine"""
        def remove(conn):
            try:
                self._affinity_service(conn, cluster_id, affinity_group_id).remove()
            except sdk.NotFoundError:
                pass

        await self._run(remove)

    async def add_affinity_member(self, cluster_id, affinity_group_id, ovirt_id: str) -> None:
        await self._run(lambda conn: _add_member(
            self._affinity_service(conn, cluster_id, affinity_group_id).vms_service(), str(ovirt_id)))

    async def remove_affinity_member(self, cluster_id, affinity_group_id, ovirt_id: str) -> None:
        """Gone already (the VM, the affinity group) is fine"""
        def remove(conn):
            try:
                members = self._affinity_service(conn, cluster_id, affinity_group_id).vms_service()
                members.vm_service(str(ovirt_id)).remove()
            except sdk.NotFoundError:
                pass

        await self._run(remove)

    async def cluster_hosts(self, cluster_id) -> int:
        """How many hosts the cluster has, those in maintenance too"""
        def read(conn):
            return sum(1 for host in conn.system_service().hosts_service().list()
                       if host.cluster is not None and host.cluster.id == str(cluster_id))

        return await self._run(read)

    async def up_hosts(self) -> frozenset[str]:
        """Ids of the hosts that can run VMs now"""
        return await self._run(lambda conn: frozenset(
            host.id for host in conn.system_service().hosts_service().list() if host.status == types.HostStatus.UP))

    async def nic_networks(self, template_id, vnic_profiles: list[dict]) -> list[str]:
        """
        Names of the networks the NICs of a new VM are on: the NICs of the template, with the
        vNIC profiles a launch template version assigns ([{nic, vnic_profile_id}])
        """
        def read(conn):
            system = conn.system_service()
            profiles = {nic.name: nic.vnic_profile.id for nic in
                        system.templates_service().template_service(str(template_id)).nics_service().list()
                        if nic.vnic_profile is not None}
            for assignment in vnic_profiles or []:
                profiles[assignment["nic"]] = str(assignment["vnic_profile_id"])
            names = []
            for profile_id in profiles.values():
                profile = system.vnic_profiles_service().profile_service(profile_id).get()
                network = system.networks_service().network_service(profile.network.id).get()
                names.append(network.name)
            return names

        return await self._run(read)

    async def wait_for_vm_ip(self, ovirt_id: str, ctx: str, timeout: int = 300, interval: int = 5):
        elapsed = 0
        while elapsed < timeout:
            try:
                name, ip = await self.get_vm_name_and_ip(ovirt_id)
                if ip:
                    logger.info(f"{ctx} Got IP: {ip}")
                    return name, ip
                logger.debug(f"{ctx} No IP yet, waiting...")
            except VmNotFound:
                raise
            except Exception as e:
                logger.warning(f"{ctx} Error reading VM IP: {e}")
            await asyncio.sleep(interval)
            elapsed += interval
        logger.error(f"{ctx} Timeout: no IP after {timeout}s")
        return None

    # ---- templates ----

    @staticmethod
    def _get_template_sync(conn, template_id: str) -> dict:
        system = conn.system_service()
        template_service = system.templates_service().template_service(str(template_id))
        tmpl = template_service.get()
        attachments = template_service.disk_attachments_service().list()
        boot = next((a for a in attachments if a.bootable), attachments[0] if attachments else None)
        disk_gb = None
        if boot is not None:
            disk = system.disks_service().disk_service(boot.disk.id).get()
            disk_gb = (disk.provisioned_size or 0) / 1024 ** 3
        return {
            "cpu": _cpu_count(tmpl.cpu),
            "ram_gb": tmpl.memory / (1024 ** 3),
            "cluster_id": tmpl.cluster.id,
            "os_type": tmpl.os.type if tmpl.os is not None else None,
            # the cloud-init / ignition / sysprep settings new VMs inherit (None: the template has none)
            "init": _initialization_dict(tmpl.initialization),
            "disk_gb": disk_gb,
        }

    async def get_template_specs(self, template_id, fresh: bool = False) -> dict:
        """
        vCPUs, RAM (GiB), cluster, OS type, initialization and boot disk size (GiB) of a
        template; cached per process (fresh: read again)
        """
        key = str(template_id)
        if fresh or key not in self._template_specs:
            self._template_specs[key] = await self._run(self._get_template_sync, key)
        return self._template_specs[key]

    async def get_instance_type_specs(self, instance_type_id) -> dict:
        """vCPUs and RAM (GiB) of an instance type"""
        def read(conn):
            itype = conn.system_service().instance_types_service().instance_type_service(str(instance_type_id)).get()
            return {"cpu": _cpu_count(itype.cpu), "ram_gb": itype.memory / (1024 ** 3)}

        return await self._run(read)

    @staticmethod
    def _missing_references_sync(conn, version) -> list[str]:
        system = conn.system_service()
        checks = [
            ("template", version.template_id, lambda i: system.templates_service().template_service(i)),
            ("cluster", version.cluster_id, lambda i: system.clusters_service().cluster_service(i)),
            ("instance type", version.instance_type_id,
             lambda i: system.instance_types_service().instance_type_service(i)),
            ("CPU profile", version.cpu_profile_id, lambda i: system.cpu_profiles_service().profile_service(i)),
        ]
        checks += [("vNIC profile", a.vnic_profile_id, lambda i: system.vnic_profiles_service().profile_service(i))
                   for a in version.vnic_profiles]
        placement = version.placement
        if placement is not None:
            checks += [("host", i, lambda i: system.hosts_service().host_service(i)) for i in placement.host_ids]
            checks += [("affinity label", i, lambda i: system.affinity_labels_service().label_service(i))
                       for i in placement.affinity_label_ids]

        missing = []

        def check(kind, ref, service):
            try:
                return service(str(ref)).get()
            except sdk.NotFoundError:
                missing.append(f"{kind} {ref}")
                return None

        found = {}
        for kind, ref, service in checks:
            if ref is not None:
                found[kind] = check(kind, ref, service)

        if placement is not None and placement.affinity_group_ids:
            cluster_id = version.cluster_id or (found.get("template") and found["template"].cluster.id)
            if cluster_id:
                groups = system.clusters_service().cluster_service(str(cluster_id)).affinity_groups_service()
                for group_id in placement.affinity_group_ids:
                    check("affinity group", group_id, groups.group_service)
        return missing

    async def missing_references(self, version) -> list[str]:
        """The engine objects a launch template version names that do not exist ('<kind> <id>')"""
        return await self._run(self._missing_references_sync, version)

    # ---- events ----

    async def add_event(self, event: types.Event):
        return await self._run(lambda conn: conn.system_service().events_service().add(event))


def _cpu_count(cpu) -> int:
    topo = cpu.topology
    return (topo.sockets or 1) * (topo.cores or 1) * (topo.threads or 1)


def _initialization_dict(init) -> dict | None:
    """The fields of the template initialization new VMs inherit and launch.py may lay over"""
    if init is None:
        return None
    return {key: getattr(init, key, None) for key in TEMPLATE_INIT_FIELDS}


def _add_member(vms_service, ovirt_id: str) -> None:
    """Add the VM to an affinity group / label unless it is a member already"""
    if all(vm.id != ovirt_id for vm in vms_service.list()):
        vms_service.add(types.Vm(id=ovirt_id))


def sdk_initialization(init: dict) -> types.Initialization:
    """The initialization built by launch.build_initialization as an SDK object"""
    nics = None
    if init.get("nic_configurations") is not None:
        nics = [
            types.NicConfiguration(
                name=nic["name"],
                boot_protocol=types.BootProtocol(nic.get("boot_protocol") or "dhcp"),
                on_boot=nic.get("on_boot", True),
                ip=types.Ip(address=nic.get("address"), netmask=nic.get("netmask"), gateway=nic.get("gateway"),
                            version=types.IpVersion.V4) if nic.get("address") else None,
            )
            for nic in init["nic_configurations"]
        ]
    return types.Initialization(
        host_name=init.get("host_name"),
        regenerate_ssh_keys=init.get("regenerate_ssh_keys"),
        custom_script=init.get("custom_script"),
        user_name=init.get("user_name"),
        authorized_ssh_keys=init.get("authorized_ssh_keys"),
        dns_servers=init.get("dns_servers"),
        dns_search=init.get("dns_search"),
        timezone=init.get("timezone"),
        nic_configurations=nics,
    )


def vm_spec(name: str, launch: LaunchSpec, cluster_id: str, initialization: dict | None = None) -> types.Vm:
    """
    The VM a launch template version describes. The engine copies the initialization
    (cloud-init, ignition, sysprep) of the template into the new VM and lays the one given here
    over it; launch.build_initialization sets the VM name as host name, otherwise every VM
    would get the host name of the template.
    """
    fields = {
        "name": name,
        "template": types.Template(id=str(launch.template_id)),
        "cluster": types.Cluster(id=str(cluster_id)),
    }
    if launch.cpu:
        fields["cpu"] = types.Cpu(topology=types.CpuTopology(sockets=1, cores=launch.cpu, threads=1))
    if launch.memory_gb:
        memory = launch.memory_gb * 1024 ** 3
        fields["memory"] = memory
        fields["memory_policy"] = types.MemoryPolicy(guaranteed=memory, max=memory)
    if launch.instance_type_id:
        fields["instance_type"] = types.InstanceType(id=str(launch.instance_type_id))
    if launch.cpu_profile_id:
        fields["cpu_profile"] = types.CpuProfile(id=str(launch.cpu_profile_id))
    placement = launch.placement or {}
    if placement.get("affinity") or placement.get("host_ids"):
        fields["placement_policy"] = types.VmPlacementPolicy(
            affinity=types.VmAffinity(placement["affinity"]) if placement.get("affinity") else None,
            hosts=[types.Host(id=str(host)) for host in placement.get("host_ids") or []] or None,
        )
    if launch.custom_properties:
        fields["custom_properties"] = [types.CustomProperty(name=p["name"], value=p["value"])
                                       for p in launch.custom_properties]
    if initialization is not None:
        fields["initialization"] = sdk_initialization(initialization)
    return types.Vm(**fields)


def new_instance_name(naming_template: str, db_id: uuid.UUID) -> str:
    """VM name for a new instance: '<naming_template>-<last 6 chars of the DB id>'"""
    return f"{naming_template}-{str(db_id)[-6:]}"
