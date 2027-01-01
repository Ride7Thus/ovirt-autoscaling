import asyncio
import threading
from dataclasses import replace
from types import SimpleNamespace

import ovirtsdk4 as sdk
import ovirtsdk4.types as types
import pytest

from ovirt_autoscaling import ovirt as ovirt_client
from ovirt_autoscaling.events import Notifier
from ovirt_autoscaling.launch import LaunchSpec, build_initialization
from ovirt_autoscaling.ovirt import OVirtClient, vm_spec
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

    monkeypatch.setattr(client, "_run", failing_run)
    monkeypatch.setattr(client, "find_vm_by_name", find)

    assert asyncio.run(client.create_vm("web-abc123", LAUNCH)) is created
    assert asyncio.run(client.get_vm_name("vm-1")) == "web-abc123"
    with pytest.raises(sdk.Error):
        asyncio.run(client.create_vm("other-name", LAUNCH))


@pytest.mark.parametrize("after_start, up, errors", [
    ("up", True, 0),
    ("powering_up", False, 0),   # a slow guest: not an error
    ("down", False, 1),
])
def test_start_vm_reports_an_error_only_when_the_vm_is_not_starting(monkeypatch, caplog, after_start, up, errors):
    client = OVirtClient()
    vm = SimpleNamespace(status="down")

    async def get_vm(ovirt_id):
        return vm

    async def start(fn, *args, retry=True):
        vm.status = after_start

    async def no_sleep(seconds):
        pass

    monkeypatch.setattr(client, "get_vm", get_vm)
    monkeypatch.setattr(client, "_run", start)
    monkeypatch.setattr(ovirt_client.asyncio, "sleep", no_sleep)

    with caplog.at_level("INFO"):
        assert asyncio.run(client.start_vm("vm-1", "[g:vm]")) is up
        if after_start == "powering_up":  # the next attempt finds it still starting
            assert asyncio.run(client.start_vm("vm-1", "[g:vm]")) is False
    problems = [r for r in caplog.records if r.levelname in ("WARNING", "ERROR")]
    assert len(problems) == errors


LAUNCH = LaunchSpec(launch_template_id="lt",version_number=1, template_id="tmpl", cluster_id="cluster")


@pytest.mark.parametrize("initialization, init", [
    (None, None),
    (SimpleNamespace(host_name="template-host", custom_script="#cloud-config", user_name="cloud"),
     {"custom_script": "#cloud-config", "user_name": "cloud", "authorized_ssh_keys": None, "dns_servers": None,
      "dns_search": None, "timezone": None}),
])
def test_template_specs_count_threads(initialization, init):
    topology = SimpleNamespace(sockets=1, cores=4, threads=2)
    template = SimpleNamespace(cpu=SimpleNamespace(topology=topology), memory=8 * 1024 ** 3,
                               cluster=SimpleNamespace(id="c1"), initialization=initialization,
                               os=SimpleNamespace(type="rhel_9x64"))
    attachments = [SimpleNamespace(bootable=False, disk=SimpleNamespace(id="data")),
                   SimpleNamespace(bootable=True, disk=SimpleNamespace(id="boot"))]
    sizes = {"data": 100 * 1024 ** 3, "boot": 20 * 1024 ** 3}
    conn = SimpleNamespace(system_service=lambda: SimpleNamespace(
        templates_service=lambda: SimpleNamespace(
            template_service=lambda tid: SimpleNamespace(
                get=lambda: template,
                disk_attachments_service=lambda: SimpleNamespace(list=lambda: attachments))),
        disks_service=lambda: SimpleNamespace(
            disk_service=lambda did: SimpleNamespace(get=lambda: SimpleNamespace(provisioned_size=sizes[did])))))

    assert OVirtClient._get_template_sync(conn, "t1") == {
        "cpu": 8, "ram_gb": 8.0, "cluster_id": "c1", "os_type": "rhel_9x64", "init": init, "disk_gb": 20.0,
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


def test_vm_spec_sets_the_version_size_only_when_given():
    sized = vm_spec("vcluster-demo-abc123", replace(LAUNCH, cpu=8, memory_gb=16), "cluster")
    assert sized.cpu.topology.sockets == 1 and sized.cpu.topology.cores == 8
    assert sized.memory == 16 * 2 ** 30
    assert sized.memory_policy.guaranteed == sized.memory_policy.max == 16 * 2 ** 30

    plain = vm_spec("web-abc123", LAUNCH, "cluster")
    assert plain.cpu is None and plain.memory is None and plain.memory_policy is None
    assert plain.template.id == "tmpl" and plain.cluster.id == "cluster"
    assert plain.instance_type is None and plain.placement_policy is None and plain.custom_properties is None


def test_vm_spec_of_a_full_version():
    launch = replace(
        LAUNCH, instance_type_id="it-1", cpu_profile_id="cp-1",
        placement={"affinity": "pinned", "host_ids": ["h1"], "affinity_group_ids": ["ag"]},
        custom_properties=({"name": "sap_agent", "value": "true"},),
    )
    spec = vm_spec("web-abc123", launch, "other-cluster")
    assert spec.cluster.id == "other-cluster"
    assert spec.instance_type.id == "it-1" and spec.cpu_profile.id == "cp-1"
    assert spec.placement_policy.affinity == types.VmAffinity.PINNED
    assert [h.id for h in spec.placement_policy.hosts] == ["h1"]
    assert [(p.name, p.value) for p in spec.custom_properties] == [("sap_agent", "true")]


def test_vm_spec_sets_the_vm_name_as_host_name_of_templates_with_initialization():
    """
    The engine copies the template initialization (cloud-init, ignition, sysprep) into the VM and
    lays this one over it; for ignition it adds /etc/hostname from host_name itself
    """
    init = build_initialization({"custom_script": None}, None, vm_name="web-abc123", group="g", tags={})
    spec = vm_spec("web-abc123", LAUNCH, "cluster", init)
    assert spec.initialization.host_name == "web-abc123"
    assert spec.initialization.regenerate_ssh_keys is True
    # nothing else is overridden: the rest comes from the template
    assert spec.initialization.custom_script is None and spec.initialization.user_name is None

    assert vm_spec("web-abc123", LAUNCH, "cluster").initialization is None
    assert spec.disk_attachments is None

    static = build_initialization(None, {"nic_configurations": [
        {"name": "eth0", "boot_protocol": "static", "address": "10.0.0.5", "netmask": "255.255.255.0",
         "gateway": "10.0.0.1", "on_boot": True}]}, vm_name="web-abc123", group="g", tags={})
    nic = vm_spec("web-abc123", LAUNCH, "cluster", static).initialization.nic_configurations[0]
    assert nic.boot_protocol == types.BootProtocol.STATIC
    assert (nic.ip.address, nic.ip.netmask, nic.ip.gateway) == ("10.0.0.5", "255.255.255.0", "10.0.0.1")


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

    async def specs(template_id, fresh=False):
        return {"cpu": 2, "ram_gb": 4.0, "cluster_id": "template-cluster"}

    monkeypatch.setattr(client, "_run", run)
    monkeypatch.setattr(client, "get_template_specs", specs)

    init = {"host_name": "web-abc123", "regenerate_ssh_keys": True} if has_init else None
    vm = asyncio.run(client.create_vm("web-abc123", replace(LAUNCH, cluster_id=None), init))

    spec, clone = calls[0]
    assert vm.id == "vm-1"
    assert clone is True
    assert spec.disk_attachments is None
    assert spec.cluster.id == "template-cluster"  # the version names none
    assert (spec.initialization is not None) is has_init
    if has_init:
        assert spec.initialization.host_name == "web-abc123"


class FakeVmApi:
    """The services prepare_vm uses, recording the changes"""

    def __init__(self, status="down"):
        self.changes = []
        self.vm = SimpleNamespace(id="vm-1", status=status, cluster=SimpleNamespace(id="c1"))
        self.nics = [SimpleNamespace(id="n1", name="nic1", vnic_profile=SimpleNamespace(id="old"))]
        self.attachments = [SimpleNamespace(id="a1", bootable=True, disk=SimpleNamespace(id="d1"))]
        self.members = {"ag1": [], "ag2": [SimpleNamespace(id="vm-1")], "l1": []}

    def members_service(self, key):
        return SimpleNamespace(list=lambda: self.members[key],
                               add=lambda vm: self.changes.append(("member", key, vm.id)))

    def system_service(self):
        vm_service = SimpleNamespace(
            get=lambda: self.vm,
            update=lambda vm: self.changes.append(("init", vm.initialization.custom_script)),
            nics_service=lambda: SimpleNamespace(
                list=lambda: self.nics,
                add=lambda nic: self.changes.append(("add nic", nic.name, nic.vnic_profile.id)),
                nic_service=lambda nid: SimpleNamespace(
                    update=lambda nic: self.changes.append(("nic", nid, nic.vnic_profile.id)))),
            disk_attachments_service=lambda: SimpleNamespace(
                list=lambda: self.attachments,
                attachment_service=lambda aid: SimpleNamespace(
                    update=lambda a: self.changes.append(("disk", aid, a.disk.provisioned_size)))),
        )
        return SimpleNamespace(
            vms_service=lambda: SimpleNamespace(vm_service=lambda vid: vm_service),
            disks_service=lambda: SimpleNamespace(disk_service=lambda did: SimpleNamespace(
                get=lambda: SimpleNamespace(provisioned_size=10 * 1024 ** 3, status=types.DiskStatus.OK))),
            clusters_service=lambda: SimpleNamespace(cluster_service=lambda cid: SimpleNamespace(
                affinity_groups_service=lambda: SimpleNamespace(
                    group_service=lambda gid: SimpleNamespace(vms_service=lambda: self.members_service(gid))))),
            affinity_labels_service=lambda: SimpleNamespace(
                label_service=lambda lid: SimpleNamespace(vms_service=lambda: self.members_service(lid))),
        )


def runner(conn):
    """_run of a client whose SDK connection is `conn`"""
    async def run(fn, *args, retry=True):
        return fn(conn, *args)
    return run


class FakeAffinityApi:
    """The affinity groups of two clusters in the SDK's types"""

    def __init__(self):
        self.groups = {"c1": {}, "c2": {"far": types.AffinityGroup(id="far", name="asg-far")}}
        self.members = {}
        self.sent = []

    def _group(self, cluster, gid):
        def get():
            if gid not in self.groups[cluster]:
                raise sdk.NotFoundError("Entity not found")
            return self.groups[cluster][gid]

        def update(group):
            self.sent.append(group)
            get().vms_rule, get().name = group.vms_rule, group.name

        def remove():
            get()
            del self.groups[cluster][gid]

        def remove_member(vm_id):
            if vm_id not in self.members[gid]:
                raise sdk.NotFoundError("Entity not found")
            self.members[gid].remove(vm_id)

        return SimpleNamespace(get=get, update=update, remove=remove, vms_service=lambda: SimpleNamespace(
            list=lambda: [types.Vm(id=i) for i in self.members[gid]],
            add=lambda vm: self.members[gid].append(vm.id),
            vm_service=lambda vm_id: SimpleNamespace(remove=lambda: remove_member(vm_id))))

    def _cluster(self, cluster):
        def add(group):
            self.sent.append(group)
            group.id = f"ag-{len(self.sent)}"
            self.groups[cluster][group.id], self.members[group.id] = group, []
            return group

        return SimpleNamespace(affinity_groups_service=lambda: SimpleNamespace(
            add=add, list=lambda: list(self.groups[cluster].values()),
            group_service=lambda gid: self._group(cluster, gid)))

    def system_service(self):
        hosts = [types.Host(id=i, cluster=types.Cluster(id=c), status=s) for i, c, s in (
            ("h1", "c1", types.HostStatus.UP), ("h2", "c1", types.HostStatus.MAINTENANCE),
            ("h3", "c2", types.HostStatus.UP))]
        return SimpleNamespace(
            clusters_service=lambda: SimpleNamespace(list=lambda: [types.Cluster(id=c) for c in self.groups],
                                                     cluster_service=self._cluster),
            hosts_service=lambda: SimpleNamespace(list=lambda: hosts))


def test_affinity_groups(monkeypatch):
    client, api = OVirtClient(), FakeAffinityApi()
    monkeypatch.setattr(client, "_run", runner(api))

    async def scenario():
        gid = await client.add_affinity_group("c1", "asg-web", "managed", False, True)
        [made] = api.sent
        assert (made.vms_rule.enabled, made.vms_rule.positive, made.vms_rule.enforcing) == (True, False, True)
        assert made.hosts_rule.enabled is False
        await client.add_affinity_member("c1", gid, "vm-1")
        await client.add_affinity_member("c1", gid, "vm-1")  # once
        assert await client.get_affinity_group("c1", gid) == {
            "id": gid, "name": "asg-web", "description": "managed", "cluster_id": "c1", "positive": False,
            "enforcing": True, "members": {"vm-1"}}
        await client.update_affinity_group("c1", gid, "asg-shop", "managed", True, False)
        assert api.sent[-1].hosts_rule is None and api.sent[-1].vms is None  # these stay
        found = await client.find_affinity_group("asg-shop")
        assert (found["id"], found["positive"], found["enforcing"]) == (gid, True, False)
        # the names are unique over the clusters; no rule between its VMs
        far = await client.find_affinity_group("asg-far")
        assert (far["cluster_id"], far["positive"], far["enforcing"]) == ("c2", None, False)
        assert await client.find_affinity_group("other") is None
        assert await client.get_affinity_group("c1", "far") is None

        for _ in range(2):  # gone already is fine
            await client.remove_affinity_member("c1", gid, "vm-1")
            await client.remove_affinity_group("c1", gid)
        assert api.groups["c1"] == {} and api.members[gid] == []
        assert await client.cluster_hosts("c1") == 2
        assert await client.up_hosts() == {"h1", "h3"}

    asyncio.run(scenario())


def test_prepare_vm_applies_what_needs_the_vm_before_its_first_start(monkeypatch):
    client = OVirtClient()
    api = FakeVmApi()
    monkeypatch.setattr(client, "_run", runner(api))
    launch = replace(
        LAUNCH, disk_size_gb=20,
        vnic_profiles=({"nic": "nic1", "vnic_profile_id": "new"}, {"nic": "nic2", "vnic_profile_id": "p2"}),
        placement={"affinity_group_ids": ["ag1", "ag2"], "affinity_label_ids": ["l1"]},
        group_affinity=("ag1",),  # the setting of the group may name one of the version's
    )
    asyncio.run(client.prepare_vm("vm-1", launch, {"custom_script": "id: vm-1"}, "[test]"))

    assert api.changes == [
        ("nic", "n1", "new"), ("add nic", "nic2", "p2"),
        ("member", "ag1", "vm-1"), ("member", "l1", "vm-1"),  # ag2 has it already
        ("init", "id: vm-1"),
        ("disk", "a1", 20 * 1024 ** 3),
    ]

    # a VM that was started before is not changed again
    started = FakeVmApi(status="up")
    monkeypatch.setattr(client, "_run", runner(started))
    asyncio.run(client.prepare_vm("vm-1", launch, None, "[test]"))
    assert started.changes == []
