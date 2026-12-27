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
from ovirt_autoscaling.ovirt import VmNotFound  # noqa: E402
from ovirt_autoscaling.controller.policy import RuleEval  # noqa: E402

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
                     soft=True, cpu_max=1000, ram_max=10000, name="runners", kubernetes_node=False,
                     vm_cpu=None, vm_ram=None, scaling_mode="metrics", launch_template=None, version="$Default",
                     notice=0, protect_new=False, health_check="ovirt", grace=300, maintenance=None,
                     kubernetes_cluster_id=None):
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
        "kubernetes_node": kubernetes_node,
        "kubernetes_cluster_id": kubernetes_cluster_id,
        "termination_notice_seconds": notice,
        "new_instances_protected_from_scale_in": protect_new,
        "health_check_type": health_check,
        "health_check_grace_period": grace,
        "instance_maintenance_policy": None if maintenance is None else {
            "min_healthy_percentage": maintenance[0], "max_healthy_percentage": maintenance[1]},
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
        self.events: list[str] = []
        self.ready = True
        self.start_ok = True
        self.ip = "10.0.0.10"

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
        return vm

    async def prepare_vm(self, ovirt_id, launch, initialization, ctx):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        self.prepared.append((str(ovirt_id), launch, initialization))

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

    async def destroy_vm(self, ovirt_id, ctx):
        self.destroyed.append(str(ovirt_id))
        self.vms.pop(str(ovirt_id), None)
        return True

    async def add_event(self, event):
        self.events.append(event.description)
        return SimpleNamespace(id="1")

    async def get_vm_nic_ids(self, ovirt_id):
        if str(ovirt_id) not in self.vms:
            raise VmNotFound(ovirt_id)
        return [f"nic-{ovirt_id}"]

    async def nic_networks(self, template_id, vnic_profiles):
        return list(self.networks)

    networks = ("ovn-web",)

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
                 "fixed_ips": [{"subnet_id": self.SUBNET, "ip_address": self.address_of(vm_id)}]}]

    async def close(self):
        pass


class FakeMetrics:
    maturity_buffer_minutes = 1

    def __init__(self, values=None, loads=None):
        self.values = values or {}  # metric name -> value (None = no data)
        self.loads = loads or {}    # VM name -> load

    async def analyze(self, group_name, rules, instances, vm_names, now=None, kubernetes=None):
        return [RuleEval(rule, self.values.get(rule.metric_name)) for rule in rules]

    async def get_instance_loads(self, group_name, vm_names, metric_name, kubernetes=None):
        return {iid: self.loads.get(name, 0.0) for iid, name in vm_names.items()}

    async def close(self):
        pass


class FakeKubernetes:
    def __init__(self, name="[KUBERNETES]"):
        self.name = name
        self.mismatch = None
        self.retired = False
        self.protected: dict[str, str] = {}
        self.pods: dict[str, int] = {}
        self.usage: dict[str, tuple] = {}
        self.cordoned: list[str] = []
        self.uncordoned: list[str] = []
        self.deleted: list[str] = []
        self.ready_polls: dict[str, int] = {}
        self.missing: set[str] = set()
        self.cordon_ok = True
        self.error: Exception | None = None

    async def protected_nodes(self, names):
        if self.error:
            raise self.error
        return {name: reason for name, reason in self.protected.items() if name in names}

    async def node_usage(self, names):
        if self.error:
            raise self.error
        return {name: entry for name, entry in self.usage.items() if name in names}

    async def set_unschedulable(self, name, unschedulable):
        (self.cordoned if unschedulable else self.uncordoned).append(name)
        return self.cordon_ok

    async def drain_step(self, name):
        if self.error:
            raise self.error
        return self.pods.get(name, 0)

    async def get_node(self, name):
        if name in self.missing:
            return None
        left = self.ready_polls.get(name, 0)
        self.ready_polls[name] = left - 1
        status = "True" if left > 0 else "Unknown"
        return {"metadata": {"name": name}, "status": {"conditions": [{"type": "Ready", "status": status}]}}

    async def delete_node(self, name):
        self.deleted.append(name)
        return True

    async def close(self):
        pass

    async def retire(self):
        self.retired = True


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
            await asyncio.gather(*list(self._tasks), return_exceptions=True)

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


def fake_clusters(default=None, clusters=None):
    """
    The registry of Kubernetes clusters with fakes: default for [KUBERNETES], clusters
    {cluster id: FakeKubernetes} for the kubernetes_cluster rows (which the tests create)
    """
    from ovirt_autoscaling.k8s_clusters import KubernetesClusters

    clusters = {str(key): value for key, value in (clusters or {}).items()}
    made: list = []

    def factory(row, on_uid=None):
        made.append(str(row.id))
        return clusters[str(row.id)]

    registry = KubernetesClusters(default or FakeKubernetes(), factory=factory)
    registry.made = made
    return registry


def make_controller(ovirt=None, metrics=None, k8s=None, clock=None, provider=None, clusters=None):
    """
    k8s: the fake of the cluster of [KUBERNETES] (controller.kubernetes.default); clusters:
    {kubernetes_cluster id: FakeKubernetes}
    """
    from ovirt_autoscaling.events import Notifier
    from ovirt_autoscaling.controller.scaling import ScalingController

    controller = ScalingController()
    controller.ovirt = ovirt or FakeOVirt()
    controller.notifier = Notifier(controller.ovirt)
    controller.metrics = metrics or FakeMetrics()
    controller.kubernetes = fake_clusters(k8s, clusters)
    controller.dispatcher = FakeDispatcher()
    controller.lb.client = provider or FakeProvider()
    controller.register_retry_delay = 0
    if clock is not None:
        controller.clock = clock
    return controller


async def settle(controller):
    """Wait for the background tasks the controller started (and the ones they start)"""
    while controller._tasks:
        await asyncio.gather(*list(controller._tasks), return_exceptions=True)
    await controller.notifier.drain()
    await controller.dispatcher.drain()
