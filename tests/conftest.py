"""
Test helpers.

Unit tests need no services. Tests marked `requires_db` run against an empty Postgres
database given by TEST_DATABASE_URL (the schema is recreated for every test), e.g.:

    docker run -d --rm -p 55432:5432 -e POSTGRES_PASSWORD=test postgres:16
    TEST_DATABASE_URL=postgresql+asyncpg://postgres:test@localhost:55432/postgres pytest
"""
import asyncio
import os
import sys
import uuid
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")
if TEST_DATABASE_URL:
    os.environ["DATABASE_URL"] = TEST_DATABASE_URL
# Tests never talk to real oVirt / Jenkins / Prometheus
for _name in ("OS_AUTH_URL", "OS_USERNAME", "OS_PASSWORD", "OS_CACERT", "JENKINS_USER", "JENKINS_TOKEN", "JOB_NAME"):
    os.environ.pop(_name, None)
os.environ["JENKINS_URL"] = "http://jenkins.invalid"
os.environ["PROMETHEUS_URL"] = "http://prometheus.invalid"

from sqlalchemy import func  # noqa: E402

from db import crud  # noqa: E402
from db.models import Instance  # noqa: E402
from ovirt_client import VmNotFound  # noqa: E402
from scaling_policy import RuleEval  # noqa: E402

requires_db = pytest.mark.skipif(not TEST_DATABASE_URL, reason="TEST_DATABASE_URL is not set")


def run_with_db(scenario):
    """Run `await scenario()` on a fresh schema; the engine is disposed on the same event loop"""
    from db import database
    from db.models import Base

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

async def make_group(db, *, min_size=1, max_size=10, desired=2, naming="dal2-gitlab-runner",
                     soft=True, cpu_max=1000, ram_max=10000, name="runners", kubernetes_node=False,
                     vm_cpu=None, vm_ram=None):
    profile = await crud.create_cluster_configuration_profile(db, {"cpu_max": cpu_max, "ram_max": ram_max})
    return await crud.create_autoscaling_group(db, {
        "name": name,
        "template_id": uuid.uuid4(),
        "cluster_configuration_profile_id": profile.id,
        "min_size": min_size,
        "max_size": max_size,
        "desired_capacity": desired,
        "naming_template": naming,
        "ansible_role": "tvbs-runner",
        "soft_scale_down_enabled": soft,
        "kubernetes_node": kubernetes_node,
        "vm_cpu": vm_cpu,
        "vm_ram": vm_ram,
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


async def make_instance(db, group, *, status="up", provisioned=True, provisioned_ago=120, created_ago=180):
    """Instance whose timestamps lie in the past (computed on the DB clock)"""
    inst = Instance(
        id=uuid.uuid4(),
        instance_id=uuid.uuid4(),
        status=status,
        provisioned=provisioned,
        provisioned_at=(func.now() - timedelta(minutes=provisioned_ago)) if provisioned else None,
        autoscaling_group_id=group.id,
        created_at=func.now() - timedelta(minutes=created_ago),
    )
    db.add(inst)
    await db.commit()
    await db.refresh(inst)
    return inst


# ---------------------------------------------------------------------------
# Fakes of the external systems
# ---------------------------------------------------------------------------

class FakeOVirt:
    def __init__(self, cpu=2, ram_gb=4.0):
        self.specs = {"cpu": cpu, "ram_gb": ram_gb, "cluster_id": "cluster-1"}
        self.vms: dict[str, SimpleNamespace] = {}
        self.created: list[str] = []
        self.sizes: dict[str, tuple] = {}
        self.destroyed: list[str] = []
        self.events: list[str] = []
        self.ready = True
        self.start_ok = True
        self.ip = "10.0.0.10"

    def add_vm(self, ovirt_id, name, status="up"):
        self.vms[str(ovirt_id)] = SimpleNamespace(id=str(ovirt_id), name=name, status=status)

    async def get_template_specs(self, template_id):
        return self.specs

    async def create_vm(self, name, template_id, cluster_id, cpu=None, ram_gb=None):
        vm = SimpleNamespace(id=str(uuid.uuid4()), name=name, status="image_locked")
        self.vms[vm.id] = vm
        self.created.append(name)
        self.sizes[name] = (cpu, ram_gb)
        return vm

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

    async def destroy_vm(self, ovirt_id, ctx):
        self.destroyed.append(str(ovirt_id))
        self.vms.pop(str(ovirt_id), None)
        return True

    async def add_event(self, event):
        self.events.append(event.description)
        return SimpleNamespace(id="1")

    def forget(self, ovirt_id):
        pass

    def close(self):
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


class FakeJobChecker:
    def __init__(self):
        self.jobs: dict[str, int | None] = {}  # hostname -> active jobs (default 0)
        self.disabled: list[str] = []
        self.enabled: list[str] = []
        self.disable_ok = True

    async def check_multiple_instances(self, targets):
        return {iid: (self.jobs.get(host, 0), "gitlab") for iid, host in targets}

    async def get_active_jobs(self, instance_id, hostname, ip_address=None):
        return self.jobs.get(hostname, 0), "gitlab"

    async def disable_jenkins_agents(self, hostname):
        self.disabled.append(hostname)
        return self.disable_ok

    async def enable_jenkins_agents(self, hostname):
        self.enabled.append(hostname)
        return True

    def forget(self, instance_id):
        pass

    async def close(self):
        pass


class FakeKubernetes:
    def __init__(self):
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


class FakeMonitor:
    def __init__(self):
        self.started = []
        self.cancelled = []
        self.active_jobs = {}

    def is_monitoring(self, vm_id):
        return vm_id in self.active_jobs

    def start_monitoring(self, vm_id, vm_name, vm_ip, role, resume=False):
        self.started.append({"vm_id": vm_id, "vm_name": vm_name, "vm_ip": vm_ip, "role": role, "resume": resume})

    def cancel(self, vm_id):
        if self.active_jobs.pop(vm_id, None) is not None:
            self.cancelled.append(vm_id)

    async def stop(self):
        pass


def make_controller(ovirt=None, metrics=None, jobs=None, k8s=None):
    from notification_service import Notifier
    from scaling_controller import ScalingController

    controller = ScalingController()
    controller.ovirt = ovirt or FakeOVirt()
    controller.notifier = Notifier(controller.ovirt)
    controller.metrics = metrics or FakeMetrics()
    controller.job_checker = jobs or FakeJobChecker()
    controller.k8s = k8s or FakeKubernetes()
    controller.jenkins_monitor = FakeMonitor()
    return controller


async def settle(controller):
    """Wait for the background tasks the controller started (and the ones they start)"""
    while controller._tasks:
        await asyncio.gather(*list(controller._tasks), return_exceptions=True)
    await controller.notifier.drain()
