import asyncio
import functools
import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

import ovirtsdk4 as sdk
import ovirtsdk4.types as types

import config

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
BROKEN_STATES = {'unknown', 'unassigned'}


class VmNotFound(Exception):
    """The VM no longer exists in oVirt"""


def vm_status(vm) -> str:
    return str(vm.status).lower() if vm is not None and vm.status is not None else ''


def _is_transport_error(e: Exception) -> bool:
    """SDK errors without an HTTP status come from the connection itself (dead socket, SSO, ...)"""
    if isinstance(e, sdk.NotFoundError):
        return False
    return isinstance(e, sdk.Error) and getattr(e, 'code', None) is None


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
        self._template_disks: dict[str, list[str]] = {}

    # ---- connection ----

    def _connection(self) -> sdk.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sdk.Connection(
                url=config.OS_AUTH_URL,
                username=config.OS_USERNAME,
                password=config.OS_PASSWORD,
                ca_file=config.OS_CACERT,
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

    def _call(self, fn, *args, retry: bool = True):
        conn = self._connection()
        try:
            return fn(conn, *args)
        except Exception as e:
            if not _is_transport_error(e):
                raise
            self._reset_connection(conn)
            if not retry:
                raise
            logger.warning(f"[ovirt] Connection error, reconnecting: {e}")
            return fn(self._connection(), *args)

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

    async def create_vm(self, name: str, template_id, cluster_id: str, cpu: int | None = None,
                        ram_gb: int | None = None):
        """Create a VM from template. Returns the SDK Vm object"""
        preallocated = config.OVIRT_DISK_PREALLOCATED
        disk_ids = await self.get_template_disk_ids(template_id) if preallocated else None
        spec = vm_spec(name, template_id, cluster_id, cpu, ram_gb, disk_ids)

        def _add(conn):
            return conn.system_service().vms_service().add(spec, clone=preallocated)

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
        """Bring the VM to 'up'. True when it is up"""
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

        if status not in STARTABLE_STATES:
            logger.warning(f"{ctx} In non-startable state '{status}'")
            return False

        try:
            await self._run(lambda conn: self._vm_service(conn, ovirt_id).start())
        except Exception as e:
            logger.error(f"{ctx} Error starting VM: {e}")
            return False

        for _ in range(10):
            await asyncio.sleep(2)
            try:
                vm = await self.get_vm(ovirt_id)
            except Exception:
                continue
            if vm_status(vm) == 'up':
                logger.info(f"{ctx} Started successfully")
                return True

        logger.error(f"{ctx} Did not reach 'up' state")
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

    async def destroy_vm(self, ovirt_id: str, ctx: str) -> bool:
        """
        Graceful shutdown -> force stop -> remove.
        Returns True when the VM no longer exists in oVirt.
        """
        try:
            vm = await self.get_vm(ovirt_id)
        except Exception as e:
            logger.error(f"{ctx} Error fetching VM: {e}")
            return False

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
                logger.error(f"{ctx} Error fetching VM: {e}")
                return False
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
                    logger.error(f"{ctx} Failed to force stop: {e}")
                    return False

        try:
            await self._run(lambda conn: self._vm_service(conn, ovirt_id).remove())
            logger.info(f"{ctx} Deleted from oVirt")
        except sdk.NotFoundError:
            logger.warning(f"{ctx} Already deleted from oVirt")
        except Exception as e:
            logger.error(f"{ctx} Failed to delete: {e}")
            return False

        self.forget(ovirt_id)
        return True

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
        tmpl = conn.system_service().templates_service().template_service(str(template_id)).get()
        topo = tmpl.cpu.topology
        cpu_count = (topo.sockets or 1) * (topo.cores or 1) * (topo.threads or 1)
        ram_gb = tmpl.memory / (1024 ** 3)
        return {"cpu": cpu_count, "ram_gb": ram_gb, "cluster_id": tmpl.cluster.id}

    @staticmethod
    def _get_template_disk_ids_sync(conn, template_id: str) -> list[str]:
        service = conn.system_service().templates_service().template_service(str(template_id))
        return [attachment.disk.id for attachment in service.disk_attachments_service().list()]

    async def get_template_disk_ids(self, template_id) -> list[str]:
        key = str(template_id)
        if key not in self._template_disks:
            self._template_disks[key] = await self._run(self._get_template_disk_ids_sync, key)
        return self._template_disks[key]

    async def get_template_specs(self, template_id) -> dict:
        """vCPUs, RAM (GiB) and cluster of a template; cached per process"""
        key = str(template_id)
        if key not in self._template_specs:
            self._template_specs[key] = await self._run(self._get_template_sync, key)
        return self._template_specs[key]

    # ---- events ----

    async def add_event(self, event: types.Event):
        return await self._run(lambda conn: conn.system_service().events_service().add(event))


def vm_spec(name: str, template_id, cluster_id: str, cpu: int | None = None, ram_gb: int | None = None,
            disk_ids: list[str] | None = None) -> types.Vm:
    fields = {
        "name": name,
        "template": types.Template(id=str(template_id)),
        "cluster": types.Cluster(id=str(cluster_id)),
    }
    if cpu:
        fields["cpu"] = types.Cpu(topology=types.CpuTopology(sockets=1, cores=cpu, threads=1))
    if ram_gb:
        memory = ram_gb * 1024 ** 3
        fields["memory"] = memory
        fields["memory_policy"] = types.MemoryPolicy(guaranteed=memory, max=memory)
    if disk_ids:
        fields["disk_attachments"] = [
            types.DiskAttachment(disk=types.Disk(id=disk_id, format=types.DiskFormat.RAW, sparse=False))
            for disk_id in disk_ids
        ]
    return types.Vm(**fields)


def new_instance_name(naming_template: str, db_id: uuid.UUID) -> str:
    """VM name for a new instance: '<naming_template>-<last 6 chars of the DB id>'"""
    return f"{naming_template}-{str(db_id)[-6:]}"
