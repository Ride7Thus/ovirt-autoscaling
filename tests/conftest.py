"""
Test helpers.

Unit tests need no services. Tests marked `requires_db` run against an empty database given
by TEST_DATABASE_URL (the schema is recreated for every test): PostgreSQL, MariaDB or SQLite.

    docker run -d --rm -p 55432:5432 -e POSTGRES_PASSWORD=test postgres:16
    TEST_DATABASE_URL=postgresql://postgres:test@localhost:55432/postgres pytest

    docker run -d --rm -p 53306:3306 -e MARIADB_ROOT_PASSWORD=test -e MARIADB_DATABASE=test mariadb:11
    TEST_DATABASE_URL=mariadb://root:test@127.0.0.1:53306/test pytest

    TEST_DATABASE_URL=sqlite:////tmp/ovirt-autoscaling-test.db pytest
"""
import asyncio
import base64
import os
import sys
import tempfile
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
# Tests read no configuration of the host and never talk to real oVirt / Prometheus
for _name in [name for name in os.environ if name.startswith("OVIRT_AUTOSCALING")]:
    del os.environ[_name]
os.environ["OVIRT_AUTOSCALING_CONF_DIR"] = os.environ["OVIRT_AUTOSCALING_RUN_DIR"] = "/nonexistent"
if TEST_DATABASE_URL:
    os.environ["OVIRT_AUTOSCALING__DATABASE__URL"] = TEST_DATABASE_URL
os.environ["OVIRT_AUTOSCALING__PROMETHEUS__URL"] = "http://prometheus.invalid"
# the key of the secrets stored in the database (secret_box.py)
_KEY_DIR = tempfile.mkdtemp(prefix="ovirt-autoscaling-test-")
TEST_SECRET_KEY_FILE = os.path.join(_KEY_DIR, "secret.key")
with open(TEST_SECRET_KEY_FILE, "w") as _key:
    _key.write(base64.urlsafe_b64encode(os.urandom(32)).decode() + "\n")
os.environ["OVIRT_AUTOSCALING__DATABASE__SECRET_KEY_FILE"] = TEST_SECRET_KEY_FILE

from ovirt_autoscaling.db import crud  # noqa: E402
from ovirt_autoscaling.db.models import Instance  # noqa: E402
from ovirt_autoscaling.db.types import db_ago  # noqa: E402
from ovirt_autoscaling.lifecycle import initial_state  # noqa: E402
from ovirt_autoscaling.ovirt import VmNotFound, no_suitable_host  # noqa: E402
from ovirt_autoscaling.controller.policy import RuleEval  # noqa: E402

# How the engine refuses to start a VM for which a hard rule leaves no host
AFFINITY_REFUSAL = (
    'Fault reason is "Operation Failed". Fault detail is "[Cannot run VM. There is no host that satisfies current '
    "scheduling constraints. See below for details:, The host host1 did not satisfy internal filter VmAffinityGroups "
    "because it matched negative affinity rules 1 'asg-web'.]\". HTTP response code is 409.")

requires_db = pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL is not set")


def run_with_db(scenario):
    """Run `await scenario()` on a fresh schema; the engine is disposed on the same event loop"""
    from ovirt_autoscaling.db import database
    from ovirt_autoscaling.db.models import Base

    async def runner():
        async with database.engine.begin() as conn:
            await conn.run_sync(Base.metadata.drop_all)
            await conn.run_sync(Base.metadata.create_all)
        try:
            return await scenario()
        finally:
            await database.engine.dispose()

    return asyncio.run(runner())


# ---------------------------------------------------------------------------
# DB factories
# ---------------------------------------------------------------------------

async def make_launch_template(db, name=None, **data):
    """A launch template with version 1 made of `data` (template_id is made up when not given)"""
    data.setdefault("template_id", uuid.uuid4())
    init_kind = data.pop("init_kind", None)
    return await crud.create_launch_template(db, name or f"lt-{uuid.uuid4().hex[:8]}", None, data, init_kind)


async def make_group(db, *, min_size=1, max_size=10, desired=2, naming="web",
                     soft=True, cpu_max=1000, ram_max=10000, name="runners",
                     vm_cpu=None, vm_ram=None, scaling_mode="metrics", launch_template=None, version="$Default",
                     notice=0, protect_new=False, health_check="ovirt", grace=300, maintenance=None,
                     network_interfaces=None, affinity=None, suspended=()):
    """
    notice: termination_notice_seconds (0 here, so scale in goes on right away; the API's default is 120);
    maintenance: (min_healthy_percentage, max_healthy_percentage) or None
    """
    profile = await crud.create_cluster_configuration_profile(db, {"cpu_max": cpu_max, "ram_max": ram_max})
    if launch_template is None:
        launch_template = await make_launch_template(db, cpu=vm_cpu, memory_gb=vm_ram)
    return await crud.create_autoscaling_group(db, {
        "name": name,
        "launch_template_id": launch_template.id,
        "launch_template_version": version,
        "cluster_configuration_profile_id": profile.id,
        "min_size": min_size,
        "max_size": max_size,
        "desired_capacity": desired,
        "naming_template": naming,
        "scaling_mode": scaling_mode,
        "tags": {"team": "ci"},
        "soft_scale_down_enabled": soft,
        "termination_notice_seconds": notice,
        "new_instances_protected_from_scale_in": protect_new,
        "health_check_type": health_check,
        "health_check_grace_period": grace,
        "instance_maintenance_policy": None if maintenance is None else {
            "min_healthy_percentage": maintenance[0], "max_healthy_percentage": maintenance[1]},
        "network_interfaces": network_interfaces or [],
        "affinity": affinity,
        "suspended_processes": [{"process": process} for process in suspended],
    })


async def make_rule(db, group, metric="cpu", op=">", threshold=70, ep=3, adj=1):
    return await crud.create_scaling_rule(db, {
        "autoscaling_group_id": group.id,
        "metric_name": metric,
        "comparison_operator": op,
        "threshold": threshold,
        "evaluation_period": ep,
        "adjustment_value": adj,
        "adjustment_type": "absolute",
        "scaling_rule_type": "step",
    })


async def make_instance(db, group, *, status="up", provisioned=True, provisioned_ago=120, created_ago=180,
                        launch=(None, None), lifecycle_state=None, protected=False, termination_time=None):
    """
    Instance whose timestamps lie in the past (computed on the DB clock); launch: (template id,
    version); the lifecycle state follows from status and provisioned when not given
    """
    inst = Instance(
        id=uuid.uuid4(),
        instance_id=uuid.uuid4(),
        status=status,
        provisioned=provisioned,
        provisioned_at=db_ago(provisioned_ago) if provisioned else None,
        autoscaling_group_id=group.id,
        launch_template_id=launch[0],
        launch_template_version=launch[1],
        lifecycle_state=lifecycle_state or initial_state(status, provisioned),
        protected_from_scale_in=protected,
        termination_time=termination_time,
        created_at=db_ago(created_ago),
    )
    db.add(inst)
    await db.commit()
    await db.refresh(inst)
    return inst


# ---------------------------------------------------------------------------
# Fakes of the external systems
# ---------------------------------------------------------------------------

class FakeOVirt:
    def __init__(self, cpu=2, ram_gb=4.0, init=None, os_type="rhel_9x64", disk_gb=10.0):
        self.specs = {"cpu": cpu, "ram_gb": ram_gb, "cluster_id": "cluster-1", "os_type": os_type, "init": init,
                      "disk_gb": disk_gb}
        self.instance_types: dict[str, dict] = {}
        self.missing: list[str] = []  # what missing_references answers
        self.vms: dict[str, SimpleNamespace] = {}
        self.created: list[str] = []
        self.sizes: dict[str, tuple] = {}
        self.launches: dict[str, object] = {}         # VM name -> LaunchSpec
        self.initializations: dict[str, dict] = {}    # VM name -> initialization it was created with
        self.prepared: list[tuple] = []               # (VM id, LaunchSpec, initialization)
        self.destroyed: list[str] = []
        self.template_disks = ("disk1",)              # names of the disks a new VM is created with
        self.disks: dict[str, dict[str, str]] = {}    # VM id -> {disk id: name} attached
        self.deleted_disks: list[str] = []            # deleted with their VM
        self.kept_disks: list[str] = []               # detached before their VM was deleted
        self.owns: dict[str, object] = {}             # VM id -> OwnDisks of its last destroy_vm
        self.detach_ok = True
        self.storage_ok = True                        # False: a VM is deleted without its disks
        self.left_disks: set[str] = set()             # illegal: their VM is deleted, they are not
        self.delete_errors: dict[str, str] = {}       # like OVirtClient.delete_errors
        self.events: list[str] = []
        self.event_vms: dict[str, str | None] = {}    # event description -> VM id it is linked to
        self.ready = True
        self.start_ok = True
        self.ip = "10.0.0.10"
        self.affinity_groups: dict[str, dict] = {}    # id -> like OVirtClient.get_affinity_group
        self.affinity_calls: list[tuple] = []         # (operation, affinity group name, VM id or rule)
        self.hosts = 100                              # of the cluster, all up
        self.refusal = None                           # what the scheduler says to every start

    def add_vm(self, ovirt_id, name, status="up"):
        self.vms[str(ovirt_id)] = SimpleNamespace(id=str(ovirt_id), name=name, status=status)

    async def get_template_specs(self, template_id, fresh=False):
        return self.specs

    async def get_instance_type_specs(self, instance_type_id):
        return self.instance_types[str(instance_type_id)]

    async def missing_references(self, version):
        return self.missing

    async def create_vm(self, name, launch, initialization=None):
        vm = SimpleNamespace(id=str(uuid.uuid4()), name=name, status="image_locked")
        self.vms[vm.id] = vm
        self.created.append(name)
        self.sizes[name] = (launch.cpu, launch.memory_gb)
        self.launches[name] = launch
        self.initializations[name] = initialization
        self.disks[vm.id] = {f"{name}-{disk}": disk for disk in self.template_disks}
        return vm

    async def get_vm_disk_ids(self, ovirt_id):
        return sorted(self.disks.get(str(ovirt_id), {}))

    def attach_disk(self, ovirt_id, disk_id, name):
        self.disks.setdefault(str(ovirt_id), {})[disk_id] = name

    async def prepare_vm(self, ovirt_id, launch, initialization, ctx):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        self.prepared.append((str(ovirt_id), launch, initialization))
        for group_id in launch.group_affinity:
            self.affinity_groups[group_id]["members"].add(str(ovirt_id))

    async def get_vm(self, ovirt_id):
        return self.vms.get(str(ovirt_id))

    async def get_vm_name(self, ovirt_id):
        vm = self.vms.get(str(ovirt_id))
        return vm.name if vm else None

    async def wait_until_created(self, ovirt_id, ctx):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        return self.ready

    async def start_vm(self, ovirt_id, ctx):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        if self.refusal:
            import ovirtsdk4 as sdk

            raise no_suitable_host(sdk.Error(self.refusal, 409))
        for group in self.affinity_groups.values():
            # every VM of a hard "on different hosts" rule takes a host
            running = [i for i in group["members"] if i != str(ovirt_id) and i in self.vms
                       and self.vms[i].status in ("up", "paused")]
            if str(ovirt_id) in group["members"] and group["positive"] is False and group["enforcing"] \
                    and len(running) >= self.hosts:
                import ovirtsdk4 as sdk

                raise no_suitable_host(sdk.Error(AFFINITY_REFUSAL, 409))
        if self.start_ok:
            self.vms[str(ovirt_id)].status = "up"
        return self.start_ok

    async def wait_for_vm_ip(self, ovirt_id, ctx, timeout=0, interval=0):
        vm = self.vms[str(ovirt_id)]
        return (vm.name, self.ip) if self.ip else None

    async def get_vm_name_and_ip(self, ovirt_id):
        vm = self.vms.get(str(ovirt_id))
        if vm is None:
            raise VmNotFound(ovirt_id)
        return vm.name, self.ip

    async def destroy_vm(self, ovirt_id, ctx, own=None, detached=None):
        """Like OVirtClient.destroy_vm with OwnDisks by ids only (no template names here)"""
        ovirt_id = str(ovirt_id)
        self.owns[ovirt_id] = own
        attached = self.disks.get(ovirt_id, {})
        foreign = [d for d in attached if own is None or own.ids is None or d not in own.ids]
        if foreign and not self.detach_ok:
            self.delete_errors[ovirt_id] = "Could not detach the disks it was not created with, the VM stays: 409"
            return False
        for disk_id in foreign:
            self.kept_disks.append(disk_id)
            if detached is not None:
                detached.append((disk_id, attached[disk_id]))
        mine = [d for d in attached if d not in foreign]
        if self.storage_ok:
            self.deleted_disks.extend(mine)
        else:
            self.left_disks.update(mine)
        self.disks.pop(ovirt_id, None)
        existed = self.vms.pop(ovirt_id, None) is not None
        if existed and mine and not self.storage_ok:
            self.delete_errors[ovirt_id] = 'Failed to delete: Fault detail is "[]". HTTP response code is 400.'
            return False
        self.destroyed.append(ovirt_id)
        return True

    async def delete_own_disks(self, ovirt_id, ctx, own):
        left = self.left_disks & (own.ids or set())
        if left and not self.storage_ok:
            self.delete_errors[str(ovirt_id)] = "The Storage Domain is not active"
            return False
        self.left_disks -= left
        self.deleted_disks.extend(sorted(left))
        return True

    async def add_event(self, event):
        self.events.append(event.description)
        self.event_vms[event.description] = event.vm.id if event.vm else None
        return SimpleNamespace(id="1")

    async def get_vm_nic_ids(self, ovirt_id):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        return [f"nic-{ovirt_id}"]

    async def nic_networks(self, template_id, vnic_profiles):
        return list(self.networks)

    networks = ("ovn-web",)

    # ---- networks and vNIC profiles (networks.py) ----

    NET_WEB = "0e1d2c3b-0000-4000-8000-0000000000a1"     # external, attached, port security at the provider
    NET_DB = "0e1d2c3b-0000-4000-8000-0000000000a2"      # external, attached
    NET_MGMT = "0e1d2c3b-0000-4000-8000-0000000000a3"    # not external
    NET_OTHER = "0e1d2c3b-0000-4000-8000-0000000000a4"   # not attached to the cluster

    def engine_networks(self) -> dict:
        nets = getattr(self, "_engine_networks", None)
        if nets is None:
            nets = self._engine_networks = {
                self.NET_WEB: {"id": self.NET_WEB, "name": "ovn-web", "external": True, "attached": True},
                self.NET_DB: {"id": self.NET_DB, "name": "ovn-db", "external": True, "attached": True},
                self.NET_MGMT: {"id": self.NET_MGMT, "name": "ovirtmgmt", "external": False, "attached": True},
                self.NET_OTHER: {"id": self.NET_OTHER, "name": "ovn-far", "external": True, "attached": False},
            }
        return nets

    def vnic_profiles(self) -> dict:
        """profile id -> {id, name, description, network_id, security_groups}"""
        if not hasattr(self, "_profiles"):
            self._profiles = {}
            self.profiles_in_use: set[str] = set()   # the engine refuses to remove these
            self.profile_calls: list[tuple] = []
        return self._profiles

    async def network_info(self, network_id, cluster_id):
        return self.engine_networks().get(str(network_id))

    async def get_vnic_profile(self, profile_id):
        profile = self.vnic_profiles().get(str(profile_id))
        return dict(profile) if profile else None

    async def find_vnic_profile(self, network_id, name):
        return next((dict(p) for p in self.vnic_profiles().values()
                     if p["network_id"] == str(network_id) and p["name"] == name), None)

    DEFAULT_FILTER = "d2370ab4-fee3-11e9-a310-8c1645ce738e"   # vdsm-no-mac-spoofing

    async def network_external(self, network_id):
        return self.engine_networks()[str(network_id)]["external"]

    async def add_vnic_profile(self, network_id, name, description, security_groups, external):
        # the engine sets its default network filter unless told "none" (external)
        profile_id = str(uuid.uuid4())
        self.vnic_profiles()[profile_id] = {"id": profile_id, "name": name, "description": description,
                                            "network_id": str(network_id), "security_groups": security_groups,
                                            "network_filter": None if external else self.DEFAULT_FILTER}
        self.profile_calls.append(("add", name, security_groups))
        return profile_id

    async def update_vnic_profile(self, profile_id, name, description, security_groups, no_filter=False):
        profile = self.vnic_profiles()[str(profile_id)]
        profile.update(name=name, description=description, security_groups=security_groups)
        if no_filter:
            profile["network_filter"] = None
        self.profile_calls.append(("update", name, security_groups) + (("no filter",) if no_filter else ()))

    async def remove_vnic_profile(self, profile_id):
        import ovirtsdk4 as sdk

        self.vnic_profiles()
        if str(profile_id) in self.profiles_in_use:
            raise sdk.Error("Cannot remove VM network interface profile. It is in use by 1 VM")
        removed = self._profiles.pop(str(profile_id), None)
        self.profile_calls.append(("remove", removed["name"] if removed else profile_id, None))

    # ---- affinity groups (affinity.py) ----

    def add_group(self, name, cluster_id, positive=False, enforcing=False, description="", members=()) -> str:
        group_id = str(uuid.uuid4())
        self.affinity_groups[group_id] = {
            "id": group_id, "name": name, "description": description, "cluster_id": str(cluster_id),
            "positive": positive, "enforcing": enforcing, "members": set(members)}
        return group_id

    def _affinity(self, cluster_id, group_id):
        import ovirtsdk4 as sdk

        group = self.affinity_groups.get(str(group_id))
        if group is None or group["cluster_id"] != str(cluster_id):
            raise sdk.NotFoundError("Entity not found")
        return group

    async def get_affinity_group(self, cluster_id, affinity_group_id, members=True):
        group = self.affinity_groups.get(str(affinity_group_id))
        if group is None or group["cluster_id"] != str(cluster_id):
            return None
        return {**group, "members": set(group["members"])}

    async def find_affinity_group(self, name):
        return next((dict(g) for g in self.affinity_groups.values() if g["name"] == name), None)

    async def add_affinity_group(self, cluster_id, name, description, positive, enforcing):
        import ovirtsdk4 as sdk

        if await self.find_affinity_group(name) is not None:
            raise sdk.Error("Affinity Group name already exists", 409)
        self.affinity_calls.append(("add", name, (positive, enforcing)))
        return self.add_group(name, cluster_id, positive, enforcing, description)

    async def update_affinity_group(self, cluster_id, affinity_group_id, name, description, positive, enforcing):
        group = self._affinity(cluster_id, affinity_group_id)
        group.update(name=name, description=description, positive=positive, enforcing=enforcing)
        self.affinity_calls.append(("update", name, (positive, enforcing)))

    async def remove_affinity_group(self, cluster_id, affinity_group_id):
        removed = self.affinity_groups.pop(str(affinity_group_id), None)
        self.affinity_calls.append(("remove", removed["name"] if removed else None, None))

    async def add_affinity_member(self, cluster_id, affinity_group_id, ovirt_id):
        group = self._affinity(cluster_id, affinity_group_id)
        group["members"].add(str(ovirt_id))
        self.affinity_calls.append(("join", group["name"], str(ovirt_id)))

    async def remove_affinity_member(self, cluster_id, affinity_group_id, ovirt_id):
        group = self.affinity_groups.get(str(affinity_group_id))
        if group is not None:
            group["members"].discard(str(ovirt_id))
            self.affinity_calls.append(("leave", group["name"], str(ovirt_id)))

    async def cluster_hosts(self, cluster_id):
        return self.hosts

    async def up_hosts(self):
        return frozenset(range(self.hosts))

    async def get_vm_nics(self, ovirt_id):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        return {"nic1": f"nic-{ovirt_id}"}

    def forget(self, ovirt_id):
        pass

    def close(self):
        pass


class FakeProvider:
    """
    ovirt-provider-ovn in memory (the interface of lb.ProviderClient): pools with members in the
    form of the Octavia contract, a port with an address in SUBNET for every vNIC
    """
    SUBNET = "5b1d2c3e-0000-4000-8000-000000000001"
    NETWORK = "5b1d2c3e-0000-4000-8000-0000000000aa"
    configured = True

    def __init__(self):
        self.pools: dict[str, dict] = {}
        self.loadbalancers: dict[str, dict] = {}
        self.members: dict[str, dict] = {}         # member id -> member (pool_id added)
        self.no_port: set[str] = set()             # VM ids whose vNIC has no port yet
        self.addresses: dict[str, str] = {}        # VM id -> address
        self.calls: list[tuple] = []               # (operation, pool id, address or member id)
        self.down = False                          # every request fails (provider not reachable)

    def add_pool(self, pool_id=None, monitor=False) -> str:
        pool_id = str(pool_id or uuid.uuid4())
        lb_id = str(uuid.uuid4())
        self.loadbalancers[lb_id] = {"id": lb_id, "vip_subnet_id": self.SUBNET}
        self.pools[pool_id] = {"id": pool_id, "loadbalancers": [{"id": lb_id}],
                               "healthmonitor_id": str(uuid.uuid4()) if monitor else None}
        return pool_id

    def address_of(self, vm_id) -> str:
        return self.addresses.setdefault(str(vm_id), f"10.0.1.{len(self.addresses) + 10}")

    def of_pool(self, pool_id, vm_id=None) -> list[dict]:
        return [m for m in self.members.values() if m["pool_id"] == str(pool_id)
                and (vm_id is None or f"instance:{vm_id}" in m["tags"])]

    def _check(self):
        from ovirt_autoscaling.lb import ProviderError

        if self.down:
            raise ProviderError("Cannot reach ovirt-provider-ovn: connection refused")

    def _missing(self, what):
        from ovirt_autoscaling.lb import ProviderError

        return ProviderError(f"{what} could not be found", 404)

    async def get_pool(self, pool_id):
        self._check()
        if str(pool_id) not in self.pools:
            raise self._missing(f"Pool {pool_id}")
        return self.pools[str(pool_id)]

    async def get_loadbalancer(self, lb_id):
        self._check()
        return self.loadbalancers[str(lb_id)]

    async def get_subnet(self, subnet_id):
        self._check()
        if str(subnet_id) != self.SUBNET:
            raise self._missing(f"Subnet {subnet_id}")
        return {"id": self.SUBNET, "network_id": self.NETWORK}

    async def get_network(self, network_id):
        self._check()
        return {"id": self.NETWORK, "name": "ovn-web"}

    async def list_members(self, pool_id, tags):
        self._check()
        if str(pool_id) not in self.pools:
            raise self._missing(f"Pool {pool_id}")
        return [dict(m) for m in self.of_pool(pool_id) if set(tags) <= set(m["tags"])]

    async def create_member(self, pool_id, *, address, protocol_port, subnet_id, name, tags, admin_state_up=True):
        self._check()
        if str(pool_id) not in self.pools:
            raise self._missing(f"Pool {pool_id}")
        member = {
            "id": str(uuid.uuid4()), "name": name, "admin_state_up": admin_state_up, "project_id": "ovirt",
            "tenant_id": "ovirt", "provisioning_status": "ACTIVE", "operating_status": "NO_MONITOR",
            "tags": list(tags), "created_at": None, "updated_at": None, "address": address,
            "protocol_port": protocol_port, "subnet_id": str(subnet_id or self.SUBNET), "weight": 1, "backup": False,
            "monitor_address": None, "monitor_port": None, "vnic_type": "normal",
        }
        self.members[member["id"]] = {**member, "pool_id": str(pool_id)}
        self.calls.append(("create", str(pool_id), address))
        return member

    async def update_member(self, pool_id, member_id, *, admin_state_up):
        self._check()
        member = self.members.get(str(member_id))
        if member is None:
            raise self._missing(f"Member {member_id}")
        member["admin_state_up"] = admin_state_up
        self.calls.append(("drain" if not admin_state_up else "enable", str(pool_id), member["address"]))
        return member

    async def delete_member(self, pool_id, member_id):
        self._check()
        member = self.members.pop(str(member_id), None)
        if member is None:
            return False
        self.calls.append(("delete", str(pool_id), member["address"]))
        return True

    async def ports_of_device(self, device_id):
        self._check()
        vm_id = str(device_id).removeprefix("nic-")
        if vm_id in self.no_port:
            return []
        return [{"id": f"port-{vm_id}", "device_id": device_id,
                 "security_groups": list(self.port_groups.get(f"port-{vm_id}", [self.SG_DEFAULT])),
                 "fixed_ips": [{"subnet_id": self.SUBNET, "ip_address": self.address_of(vm_id)}]}]

    # ---- security groups (networks.py) ----

    SG_WEB = "5ec0c0de-0000-4000-8000-000000000001"
    SG_SSH = "5ec0c0de-0000-4000-8000-000000000002"
    SG_DEFAULT = "5ec0c0de-0000-4000-8000-0000000000df"
    # the networks of the provider by name: port security on, but on ovn-nosec
    network_names = {"ovn-web": True, "ovn-db": True, "ovn-nosec": False}

    @property
    def port_groups(self) -> dict:
        """port id -> its security groups"""
        if not hasattr(self, "_port_groups"):
            self._port_groups = {}
        return self._port_groups

    async def networks_named(self, name):
        self._check()
        if name not in self.network_names:
            return []
        return [{"id": f"net-{name}", "name": name, "port_security_enabled": self.network_names[name]}]

    async def get_security_group(self, security_group_id):
        self._check()
        if str(security_group_id) not in (self.SG_WEB, self.SG_SSH, self.SG_DEFAULT):
            raise self._missing(f"Security group {security_group_id}")
        return {"id": str(security_group_id)}

    async def set_port_security_groups(self, port_id, security_group_ids):
        self._check()
        self.port_groups[port_id] = list(security_group_ids)
        self.calls.append(("security_groups", port_id, ",".join(security_group_ids)))
        return {"id": port_id, "security_groups": list(security_group_ids)}

    async def close(self):
        pass


class FakeMetrics:
    maturity_buffer_minutes = 1

    def __init__(self, values=None, loads=None):
        self.values = values or {}  # metric name -> value (None = no data)
        self.loads = loads or {}    # VM name -> load

    async def analyze(self, group_name, rules, instances, vm_names, now=None):
        return [RuleEval(rule, self.values.get(rule.metric_name)) for rule in rules]

    async def get_instance_loads(self, group_name, vm_names, metric_name):
        return {iid: self.loads.get(name, 0.0) for iid, name in vm_names.items()}

    async def close(self):
        pass


class FakeDispatcher:
    """Records the messages instead of delivering them; every one is 'delivered'"""

    def __init__(self):
        self.sent: list[tuple[str, dict]] = []   # (target name, message)
        self.fail: set[str] = set()              # names of targets deliver() fails for
        self._tasks: set[asyncio.Task] = set()

    def send(self, target, message, *, group=None, on_delivered=None):
        self.sent.append((target.name, message))
        if on_delivered is not None:
            task = asyncio.get_running_loop().create_task(on_delivered())
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def deliver(self, target, message, group=None):
        from ovirt_autoscaling.notifications import DeliveryError

        if target.name in self.fail:
            raise DeliveryError("HTTP 500")
        self.sent.append((target.name, message))

    def events(self, name: str | None = None) -> list[str]:
        return [m.get("Event") or m.get("LifecycleTransition") for n, m in self.sent if name in (None, n)]

    async def drain(self, timeout=5):
        while self._tasks:
            await asyncio.wait(list(self._tasks))

    async def close(self):
        pass


class FakeClock:
    """The controller's clock, moved by the tests"""

    def __init__(self):
        from datetime import datetime, timezone

        self.now = datetime.now(timezone.utc)

    def __call__(self):
        return self.now

    def advance(self, seconds: float):
        from datetime import timedelta

        self.now += timedelta(seconds=seconds)


def make_controller(ovirt=None, metrics=None, clock=None, provider=None):
    from ovirt_autoscaling.events import Notifier
    from ovirt_autoscaling.controller.scaling import ScalingController

    controller = ScalingController()
    controller.ovirt = ovirt or FakeOVirt()
    controller.notifier = Notifier(controller.ovirt)
    controller.metrics = metrics or FakeMetrics()
    controller.dispatcher = FakeDispatcher()
    controller.lb.client = provider or FakeProvider()
    controller.register_retry_delay = 0
    if clock is not None:
        controller.clock = clock
    return controller


async def settle(controller):
    """Wait for the background tasks the controller started (and the ones they start)"""
    while controller._tasks:
        # not gather(): with every task done already it does not yield to the loop, and the
        # callbacks that take them out of _tasks would never run
        await asyncio.wait(list(controller._tasks))
    await controller.notifier.drain()
    await controller.dispatcher.drain()
