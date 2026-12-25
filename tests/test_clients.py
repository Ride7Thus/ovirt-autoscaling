import asyncio
import threading
from types import SimpleNamespace

import ovirtsdk4 as sdk
import pytest

from ovirt_autoscaling import ovirt as ovirt_client
from ovirt_autoscaling.events import Notifier
from ovirt_autoscaling.ovirt import OVirtClient
from tests.conftest import FakeOVirt


def test_notifier_throttles_repeated_messages():
    ovirt = FakeOVirt()
    notifier = Notifier(ovirt, origin="test")

    async def scenario():
        for _ in range(3):
            notifier.send_warning("[g] Cannot scale up (limit reached)", throttle_key="g:limit")
        notifier.send_info("[g] other message")
        await notifier.drain()
        notifier.reset("g:limit")
        notifier.send_warning("[g] Cannot scale up (limit reached)", throttle_key="g:limit")
        await notifier.drain()

    asyncio.run(scenario())
    assert ovirt.events == [
        "[g] Cannot scale up (limit reached)",
        "[g] other message",
        "[g] Cannot scale up (limit reached)",
    ]


class FakeConnection:
    def __init__(self, fail_times=0, error=None):
        self.fail_times, self.error = fail_times, error
        self.closed = False
        self.calls = 0

    def close(self, logout=True):
        self.closed = True


def test_shared_connection_is_reused_and_reset_on_transport_errors(monkeypatch):
    connections = []

    def factory(**kwargs):
        conn = FakeConnection()
        connections.append(conn)
        return conn

    monkeypatch.setattr(ovirt_client.sdk, "Connection", factory)
    client = OVirtClient()

    assert client._call(lambda conn: id(conn)) == client._call(lambda conn: id(conn))
    assert len(connections) == 1

    attempts = []

    def flaky(conn):
        attempts.append(conn)
        if len(attempts) == 1:
            raise sdk.Error("Failed to read response: [(55, 'Bad file descriptor')]")
        return "ok"

    assert client._call(flaky) == "ok"
    assert len(connections) == 2 and connections[0].closed
    assert attempts[0] is not attempts[1]

    # HTTP errors are not retried
    with pytest.raises(sdk.NotFoundError):
        client._call(lambda conn: (_ for _ in ()).throw(sdk.NotFoundError("gone", code=404)))
    assert len(connections) == 2


def test_create_vm_adopts_vm_created_by_failed_request(monkeypatch):
    client = OVirtClient()
    created = SimpleNamespace(id="vm-1", name="web-abc123", status="image_locked")

    async def failing_run(fn, *args, retry=True):
        raise sdk.Error("Failed to read response")

    async def find(name):
        return created if name == created.name else None

    async def specs(template_id):
        return {"cpu": 2, "ram_gb": 4.0, "cluster_id": "cluster", "has_init": True}

    monkeypatch.setattr(client, "_run", failing_run)
    monkeypatch.setattr(client, "find_vm_by_name", find)
    monkeypatch.setattr(client, "get_template_specs", specs)

    assert asyncio.run(client.create_vm("web-abc123", "tmpl", "cluster")) is created
    assert asyncio.run(client.get_vm_name("vm-1")) == "web-abc123"
    with pytest.raises(sdk.Error):
        asyncio.run(client.create_vm("other-name", "tmpl", "cluster"))


@pytest.mark.parametrize("initialization, has_init", [
    (None, False),
    (SimpleNamespace(host_name="template-host", custom_script="#cloud-config"), True),
])
def test_template_specs_count_threads(initialization, has_init):
    topology = SimpleNamespace(sockets=1, cores=4, threads=2)
    template = SimpleNamespace(cpu=SimpleNamespace(topology=topology), memory=8 * 1024 ** 3,
                               cluster=SimpleNamespace(id="c1"), initialization=initialization)
    conn = SimpleNamespace(system_service=lambda: SimpleNamespace(
        templates_service=lambda: SimpleNamespace(
            template_service=lambda tid: SimpleNamespace(get=lambda: template))))

    assert OVirtClient._get_template_sync(conn, "t1") == {
        "cpu": 8, "ram_gb": 8.0, "cluster_id": "c1", "has_init": has_init,
    }


def test_ovirt_calls_run_in_parallel_with_own_connections_and_timeout(monkeypatch):
    connections, options = [], []

    def factory(**kwargs):
        options.append(kwargs)
        connections.append(FakeConnection())
        return connections[-1]

    monkeypatch.setattr(ovirt_client.sdk, "Connection", factory)
    monkeypatch.setattr(ovirt_client.config, "OVIRT_CONNECTIONS", 2)
    client = OVirtClient()
    barrier = threading.Barrier(2, timeout=5)

    def call(conn):
        barrier.wait()  # raises BrokenBarrierError if the calls were serialised
        return conn

    async def scenario():
        return await asyncio.gather(client._run(call), client._run(call))

    first, second = asyncio.run(scenario())
    assert first is not second
    assert all(o["timeout"] == ovirt_client.config.OVIRT_REQUEST_TIMEOUT for o in options)
    client.close()
    assert all(c.closed for c in connections)


def test_vm_spec_sets_the_group_size_only_when_given():
    from ovirt_autoscaling.ovirt import vm_spec

    sized = vm_spec("vcluster-demo-abc123", "tmpl", "cluster", cpu=8, ram_gb=16)
    assert sized.cpu.topology.sockets == 1 and sized.cpu.topology.cores == 8
    assert sized.memory == 16 * 2 ** 30
    assert sized.memory_policy.guaranteed == sized.memory_policy.max == 16 * 2 ** 30

    plain = vm_spec("web-abc123", "tmpl", "cluster")
    assert plain.cpu is None and plain.memory is None and plain.memory_policy is None
    assert plain.template.id == "tmpl" and plain.cluster.id == "cluster"


def test_vm_spec_sets_the_vm_name_as_host_name_of_templates_with_initialization():
    """
    The engine copies the template initialization (cloud-init, ignition, sysprep) into the VM and
    merges this one into it; for ignition it adds /etc/hostname from host_name itself
    """
    from ovirt_autoscaling.ovirt import vm_spec

    spec = vm_spec("web-abc123", "tmpl", "cluster", has_init=True)
    assert spec.initialization.host_name == "web-abc123"
    assert spec.initialization.regenerate_ssh_keys is True
    # nothing else is overridden: the rest comes from the template
    assert spec.initialization.custom_script is None and spec.initialization.user_name is None

    assert vm_spec("web-abc123", "tmpl", "cluster").initialization is None
    assert vm_spec("web-abc123", "tmpl", "cluster", has_init=True).disk_attachments is None


@pytest.mark.parametrize("has_init", [True, False])
def test_create_vm_clones_the_template_disks_in_their_format(monkeypatch, has_init):
    client = OVirtClient()
    calls = []

    class Vms:
        def add(self, vm, clone=None):
            calls.append((vm, clone))
            return SimpleNamespace(id="vm-1", name=vm.name, status="image_locked")

    conn = SimpleNamespace(system_service=lambda: SimpleNamespace(vms_service=lambda: Vms()))

    async def run(fn, *args, retry=True):
        return fn(conn, *args)

    async def specs(template_id):
        return {"cpu": 2, "ram_gb": 4.0, "cluster_id": "cluster", "has_init": has_init}

    monkeypatch.setattr(client, "_run", run)
    monkeypatch.setattr(client, "get_template_specs", specs)

    vm = asyncio.run(client.create_vm("web-abc123", "tmpl", "cluster"))

    spec, clone = calls[0]
    assert vm.id == "vm-1"
    assert clone is True
    assert spec.disk_attachments is None
    assert (spec.initialization is not None) is has_init
    if has_init:
        assert spec.initialization.host_name == "web-abc123"
