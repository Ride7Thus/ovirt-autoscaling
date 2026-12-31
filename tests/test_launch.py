"""Launch templates: the initialization a VM gets, the checks of a version, versions in the DB, API and controller"""
import asyncio
import uuid

import pydantic
import pytest

from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.crud import Conflict
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.schemas import LaunchTemplateData
from ovirt_autoscaling.launch import (
    InvalidVersion,
    LaunchSpec,
    build_initialization,
    check_custom_script,
    check_naming_template,
    check_version,
    init_kind,
    render,
)
from tests.conftest import (
    FakeOVirt,
    make_controller,
    make_group,
    make_instance,
    make_launch_template,
    requires_db,
    run_with_db,
    settle,
)
from tests.test_api import api, make_profile

TEMPLATE_INIT = {"custom_script": "#cloud-config\npackages: [nginx]\n", "user_name": "cloud",
                 "authorized_ssh_keys": "ssh-ed25519 AAAA template", "dns_servers": None, "dns_search": None,
                 "timezone": None}


# ---------------------------------------------------------------------------
# Initialization: template, then version, then the VM name as host name
# ---------------------------------------------------------------------------

def test_initialization_lays_the_version_over_the_template_and_names_the_host():
    version = {"authorized_ssh_keys": "ssh-ed25519 AAAA version", "timezone": "Europe/Moscow",
               "custom_script": "#cloud-config\nwrite_files:\n- path: /etc/role\n  content: {{ group }}/{{ tags.role }}\n"}
    init = build_initialization(TEMPLATE_INIT, version, vm_name="web-abc123", group="web", tags={"role": "front"})
    assert init == {
        "custom_script": "#cloud-config\nwrite_files:\n- path: /etc/role\n  content: web/front\n",
        "user_name": "cloud",                                    # the template's
        "authorized_ssh_keys": "ssh-ed25519 AAAA version",       # the version's wins
        "timezone": "Europe/Moscow",
        "host_name": "web-abc123",                               # always the VM name
        "regenerate_ssh_keys": True,
    }
    # without a script of its own the version keeps the template's
    kept = build_initialization(TEMPLATE_INIT, {"timezone": "UTC"}, vm_name="web-abc123", group="web", tags={})
    assert kept["custom_script"] == TEMPLATE_INIT["custom_script"]
    # the version may keep the template's SSH host keys
    assert build_initialization(None, {"regenerate_ssh_keys": False}, vm_name="v", group="g",
                                tags={})["regenerate_ssh_keys"] is False


def test_no_initialization_without_one_in_the_template_or_the_version():
    """A template without initialization is not built for a payload: it gets none"""
    assert build_initialization(None, None, vm_name="web-abc123", group="web", tags={}) is None
    assert build_initialization(None, {}, vm_name="web-abc123", group="web", tags={}) is None
    only_version = build_initialization(None, {"user_name": "admin"}, vm_name="web-abc123", group="web", tags={})
    assert only_version == {"user_name": "admin", "host_name": "web-abc123", "regenerate_ssh_keys": True}


def test_placeholders_are_filled_when_known():
    script = "{{ vm_name }} {{vm_id}} {{ group }} {{ tags.env }} {{ tags.missing }}"
    assert render(script, vm_name="web-1", group="web", tags={"env": "prod"}) == "web-1 {{vm_id}} web prod "
    assert render(script, vm_name="web-1", vm_id="id-1", group="web", tags={}) == "web-1 id-1 web  "


def test_vm_id_is_filled_in_before_the_first_start():
    template_init = {"custom_script": "#cloud-config\nbootcmd: [echo {{ vm_id }}]\n"}
    init = build_initialization(template_init, None, vm_name="web-1", group="web", tags={})
    assert "{{ vm_id }}" in init["custom_script"]
    init = build_initialization(template_init, None, vm_name="web-1", group="web", tags={}, vm_id="id-1")
    assert init["custom_script"] == "#cloud-config\nbootcmd: [echo id-1]\n"


# ---------------------------------------------------------------------------
# Checks of a version
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("os_type, kind", [
    ("rhel_9x64", "cloud_init"), ("other_linux", "cloud_init"), (None, "cloud_init"),
    ("rhcos_x64", "ignition"), ("windows_2022", "sysprep"),
])
def test_init_kind_follows_the_os_type(os_type, kind):
    assert init_kind(os_type) == kind


@pytest.mark.parametrize("kind, script, error", [
    ("cloud_init", "#cloud-config\nhostname: {{ vm_name }}\nruncmd: [echo {{ tags.env }}]\n", None),
    ("cloud_init", "", None),
    ("cloud_init", "packages: [nginx\n", "not valid YAML"),
    ("cloud_init", "#!/bin/sh\necho hi\n", "YAML mapping"),
    ("cloud_init", "x: {{ admin_password }}\n", "unknown placeholder(s) admin_password"),
    ("ignition", '{"ignition": {"version": "3.1.0"}, "passwd": {"users": [{"name": "{{ group }}"}]}}', None),
    ("ignition", '{"ignition": {"version": "3.1.0"}', "not valid JSON"),
    ("ignition", '{"storage": {"files": [{"path": "/etc/hostname", "contents": {"source": "data:,x"}}]}}',
     "/etc/hostname"),
    ("sysprep", "<unattend><ComputerName>{{ vm_name }}</ComputerName></unattend>", None),
    ("sysprep", "<unattend>", "not valid XML"),
])
def test_custom_script_must_be_what_the_guest_reads(kind, script, error):
    if error is None:
        check_custom_script(kind, script)
    else:
        with pytest.raises(InvalidVersion, match=error.replace("(", r"\(").replace(")", r"\)")):
            check_custom_script(kind, script)


def test_sysprep_names_are_windows_computer_names():
    check_naming_template("sysprep", "winsrv01")  # 8 + '-abc123' = 15
    with pytest.raises(InvalidVersion, match="at most 8"):
        check_naming_template("sysprep", "winsrv012")
    check_naming_template("cloud_init", "a-very-long-naming-template")


def test_version_data_is_consistent():
    with pytest.raises(pydantic.ValidationError, match="instance_type_id"):
        LaunchTemplateData(template_id=uuid.uuid4(), instance_type_id=uuid.uuid4(), cpu=2)
    with pytest.raises(pydantic.ValidationError, match="static configuration needs address"):
        LaunchTemplateData(template_id=uuid.uuid4(),
                           initialization={"nic_configurations": [{"name": "eth0", "boot_protocol": "static"}]})
    with pytest.raises(pydantic.ValidationError, match="every NIC may be given once"):
        LaunchTemplateData(template_id=uuid.uuid4(), vnic_profiles=[{"nic": "nic1", "vnic_profile_id": uuid.uuid4()},
                                                                     {"nic": "nic1", "vnic_profile_id": uuid.uuid4()}])


def test_version_is_checked_against_the_engine():
    ovirt = FakeOVirt(init=TEMPLATE_INIT, disk_gb=20.0)

    def check(**data):
        return asyncio.run(check_version(ovirt, LaunchTemplateData(template_id=uuid.uuid4(), **data)))

    assert check() == ("cloud_init", [])
    kind, warnings = check(initialization={"nic_configurations": [
        {"name": "eth0", "boot_protocol": "static", "address": "10.0.0.5", "netmask": "255.255.255.0"}]})
    assert kind == "cloud_init" and "10.0.0.5" in warnings[0]
    with pytest.raises(InvalidVersion, match="disks only grow"):
        check(disk_size_gb=10)
    assert check(disk_size_gb=30)[0] == "cloud_init"
    with pytest.raises(InvalidVersion, match="not valid YAML"):
        check(initialization={"custom_script": "a: [b"})

    ovirt.missing = ["vNIC profile 1234"]
    with pytest.raises(InvalidVersion, match="Not found in the engine: vNIC profile 1234"):
        check()

    # a template without initialization and a version without one: the VM gets none
    assert asyncio.run(check_version(FakeOVirt(), LaunchTemplateData(template_id=uuid.uuid4()))) == (None, [])
    windows = FakeOVirt(os_type="windows_2022")
    with pytest.raises(InvalidVersion, match="not valid XML"):
        asyncio.run(check_version(windows, LaunchTemplateData(template_id=uuid.uuid4(),
                                                              initialization={"custom_script": "<a>"})))


# ---------------------------------------------------------------------------
# Versions in the database
# ---------------------------------------------------------------------------

@requires_db
def test_default_and_latest_versions():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "web", cpu=2)
            second = await crud.create_launch_template_version(db, template.id, {"template_id": uuid.uuid4(), "cpu": 4},
                                                               None)
            third = await crud.create_launch_template_version(db, template.id, {"template_id": uuid.uuid4(), "cpu": 8},
                                                              "cloud_init")
            assert (second.version_number, third.version_number) == (2, 3)

            async def cpu(ref):
                return (await crud.resolve_launch_template_version(db, template.id, ref)).cpu

            assert (await cpu("$Default"), await cpu("$Latest"), await cpu("2")) == (2, 8, 4)
            assert await crud.resolve_launch_template_version(db, template.id, "7") is None
            assert await crud.resolve_launch_template_version(db, uuid.uuid4(), "$Default") is None

            template_id = template.id
            await crud.update_launch_template(db, template_id, {"default_version": 2})
            assert await cpu("$Default") == 4
            with pytest.raises(ValueError, match="Version 9 does not exist"):
                await crud.update_launch_template(db, template_id, {"default_version": 9})
            assert [v.version_number for v in await crud.list_launch_template_versions(db, template_id)] == [3, 2, 1]

    run_with_db(scenario)


@requires_db
def test_versions_in_use_are_kept():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "web")
            template_id = template.id  # a refused change rolls back, which expires the loaded rows
            for _ in range(3):
                await crud.create_launch_template_version(db, template_id, {"template_id": uuid.uuid4()}, None)
            group = await make_group(db, launch_template=template, version="2")
            await make_instance(db, group, launch=(template_id, 3))

            for number, reason in [(1, "default version"), (4, "latest version"), (2, "launched by"),
                                   (3, "Instances were created")]:
                with pytest.raises(Conflict, match=reason):
                    await crud.delete_launch_template_version(db, template_id, number)
            assert await crud.delete_launch_template_version(db, template_id, 9) is None

            with pytest.raises(Conflict, match="used by autoscaling group"):
                await crud.delete_launch_template(db, template_id)
            with pytest.raises(Conflict, match="named web exists"):
                await make_launch_template(db, "web")

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

def version_payload(**overrides):
    return {"template_id": str(uuid.uuid4()), "cpu": 2, "memory_gb": 4, **overrides}


@requires_db
def test_launch_templates_and_versions_api(monkeypatch):
    controller = make_controller(ovirt=FakeOVirt(init=TEMPLATE_INIT))
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        resp = await client.post("/launch-templates", json={"name": "web", "version": version_payload()})
        assert resp.status_code == 201
        template = resp.json()
        assert (template["default_version"], template["latest_version"]) == (1, 1)
        assert (await client.post("/launch-templates", json={"name": "web", "version": version_payload()})
                ).status_code == 409
        url = f"/launch-templates/{template['id']}"

        # a new version made from v1: only the fields given change
        resp = await client.post(f"{url}/versions", json={
            "source_version": 1, "memory_gb": 8, "description": "more RAM",
            "initialization": {"custom_script": "#cloud-config\nruncmd: [echo {{ vm_name }}]\n",
                               "nic_configurations": [{"name": "eth0", "boot_protocol": "static",
                                                       "address": "10.0.0.5", "netmask": "255.255.255.0"}]},
        })
        assert resp.status_code == 201
        v2 = resp.json()
        assert (v2["version_number"], v2["cpu"], v2["memory_gb"], v2["init_kind"]) == (2, 2, 8, "cloud_init")
        assert "10.0.0.5" in v2["warnings"][0]
        assert v2["initialization"]["nic_configurations"][0]["address"] == "10.0.0.5"
        assert v2["initialization"]["user_name"] is None  # not given: the template's

        latest = (await client.get(f"{url}/versions/$Latest")).json()
        assert latest["version_number"] == 2 and latest["warnings"] == []
        assert (await client.get(f"{url}/versions/$Default")).json()["version_number"] == 1
        assert (await client.get(f"{url}/versions/3")).status_code == 404
        assert (await client.get(f"{url}/versions/latest")).status_code == 422
        assert [v["version_number"] for v in (await client.get(f"{url}/versions")).json()] == [2, 1]

        # the version is checked
        assert (await client.post(f"{url}/versions", json={"cpu": 4})).status_code == 422  # no template_id
        resp = await client.post(f"{url}/versions", json={"source_version": 9})
        assert resp.status_code == 422 and "Version 9" in resp.json()["detail"]
        resp = await client.post(f"{url}/versions", json={"source_version": 1, "instance_type_id": str(uuid.uuid4())})
        assert resp.status_code == 422 and resp.json()["detail"][0]["loc"][0] == "body"
        resp = await client.post(f"{url}/versions", json=version_payload(initialization={"custom_script": "a: [b"}))
        assert resp.status_code == 422 and "YAML" in resp.json()["detail"]
        controller.ovirt.missing = ["template 1234"]
        resp = await client.post(f"{url}/versions", json=version_payload())
        assert resp.status_code == 422 and "template 1234" in resp.json()["detail"]
        controller.ovirt.missing = []

        resp = await client.patch(url, json={"default_version": 2, "description": "web servers"})
        assert resp.status_code == 200 and resp.json()["default_version"] == 2
        assert (await client.patch(url, json={"default_version": 5})).status_code == 422
        assert (await client.delete(f"{url}/versions/2")).status_code == 409  # the default and latest one
        assert (await client.delete(f"{url}/versions/1")).status_code == 204  # nothing uses it any more
        assert (await client.delete(f"{url}/versions/1")).status_code == 404
        assert [t["name"] for t in (await client.get("/launch-templates")).json()] == ["web"]
        assert (await client.delete(url)).status_code == 204
        assert (await client.get(url)).status_code == 404

    api(scenario)


@requires_db
def test_groups_launch_an_existing_version(monkeypatch):
    controller = make_controller(ovirt=FakeOVirt(os_type="windows_2022", init={"custom_script": None}))
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        profile = await make_profile(client)
        template = (await client.post("/launch-templates", json={"name": "win", "version": version_payload()})).json()
        group = {"name": "win", "launch_template_id": template["id"], "cluster_configuration_profile_id": profile["id"],
                 "min_size": 0, "max_size": 2, "desired_capacity": 0, "naming_template": "winsrv"}

        resp = await client.post("/groups", json={**group, "launch_template_id": str(uuid.uuid4())})
        assert resp.status_code == 422 and "does not exist" in resp.json()["detail"]
        resp = await client.post("/groups", json={**group, "launch_template_version": "4"})
        assert resp.status_code == 422 and "no version 4" in resp.json()["detail"]
        assert (await client.post("/groups", json={**group, "launch_template_version": "v1"})).status_code == 422
        # sysprep: the VM name is the Windows computer name
        resp = await client.post("/groups", json={**group, "naming_template": "windows-server"})
        assert resp.status_code == 422 and "at most 8" in resp.json()["detail"]

        created = (await client.post("/groups", json={**group, "launch_template_version": "$Latest"})).json()
        assert created["launch_template_version"] == "$Latest"
        resp = await client.patch(f"/groups/{created['id']}", json={"naming_template": "windows-server"})
        assert resp.status_code == 422
        resp = await client.patch(f"/groups/{created['id']}", json={"launch_template_version": "1"})
        assert resp.status_code == 200 and resp.json()["launch_template_version"] == "1"

        # the template is used: it stays
        resp = await client.delete(f"/launch-templates/{template['id']}")
        assert resp.status_code == 409 and "win" in resp.json()["detail"]

    api(scenario)


# ---------------------------------------------------------------------------
# Controller
# ---------------------------------------------------------------------------

@requires_db
def test_new_vms_are_launched_from_the_version_of_the_group():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "web", cpu=2, memory_gb=4)
            await crud.create_launch_template_version(db, template.id, {
                "template_id": uuid.uuid4(), "cpu": 4, "memory_gb": 8, "tags": {"env": "dev", "team": "lt"},
                "initialization": {"custom_script": "#cloud-config\nruncmd: [echo {{ vm_id }} {{ tags.team }}]\n"},
            }, "cloud_init")
            group = await make_group(db, desired=1, launch_template=template, version="$Latest", naming="web")
        ovirt = FakeOVirt(init={"custom_script": None, "user_name": "cloud"})
        controller = make_controller(ovirt=ovirt)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        name = ovirt.created[0]
        assert ovirt.sizes[name] == (4, 8)
        init = ovirt.initializations[name]
        assert init["host_name"] == name and init["user_name"] == "cloud"
        # the group tag wins over the version's; {{ vm_id }} waits for the VM
        assert init["custom_script"] == "#cloud-config\nruncmd: [echo {{ vm_id }} ci]\n"
        vm_id, launch, prepared_init = ovirt.prepared[0]
        assert launch.version_number == 2
        assert prepared_init["custom_script"] == f"#cloud-config\nruncmd: [echo {vm_id} ci]\n"

        async with get_db() as db:
            instance = (await crud.get_instances_by_group(db, group.id))[0]
        assert (instance.launch_template_id, instance.launch_template_version) == (template.id, 2)
        assert instance.provisioned

    run_with_db(scenario)


@requires_db
def test_profile_limit_counts_the_vms_of_the_version():
    async def scenario():
        async with get_db() as db:
            itype = uuid.uuid4()
            template = await make_launch_template(db, "big", instance_type_id=itype)
            group = await make_group(db, desired=5, max_size=10, cpu_max=16, ram_max=64, launch_template=template)
        ovirt = FakeOVirt(cpu=1, ram_gb=1.0)
        ovirt.instance_types[str(itype)] = {"cpu": 8, "ram_gb": 16.0}
        controller = make_controller(ovirt=ovirt)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert len(ovirt.created) == 2  # 16 vCPUs / 8 of the instance type

    run_with_db(scenario)


@requires_db
def test_a_changed_desired_capacity_leaves_no_transaction_open():
    """SQLite: the other sessions of the evaluation would wait 30 s for it and fail"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=5, max_size=10)
        controller = make_controller()
        async with get_db() as db:
            await controller._set_desired(db, group, 2)
            assert not db.in_transaction() and group.desired_capacity == 2

    run_with_db(scenario)


@requires_db
def test_a_resumed_vm_is_prepared_with_the_version_it_was_created_with():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "web", disk_size_gb=20)
            group = await make_group(db, desired=1, launch_template=template)
            instance = await make_instance(db, group, status="down", provisioned=False, launch=(template.id, 1))
            await crud.create_launch_template_version(db, template.id, {"template_id": uuid.uuid4(),
                                                                        "disk_size_gb": 40}, None)
            await crud.update_launch_template(db, template.id, {"default_version": 2})
        ovirt = FakeOVirt()
        ovirt.add_vm(instance.instance_id, "web-resumed", status="down")
        controller = make_controller(ovirt=ovirt)

        await controller.recover_inflight_instances()
        await settle(controller)
        (vm_id, launch, _), = ovirt.prepared
        assert (vm_id, launch.version_number, launch.disk_size_gb) == (str(instance.instance_id), 1, 20)

    run_with_db(scenario)


@requires_db
def test_no_vms_without_the_version():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "web")
            group = await make_group(db, desired=1, launch_template=template)
            await crud.update_autoscaling_group(db, group.id, {"launch_template_version": "5"})
        controller = make_controller()

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.created == []
        assert any("launch template version 5 not found" in e for e in controller.ovirt.events)

    run_with_db(scenario)


def test_launch_spec_is_plain_data():
    from types import SimpleNamespace

    version = SimpleNamespace(
        launch_template_id=uuid.uuid4(), version_number=3, template_id=uuid.uuid4(), cluster_id=None, cpu=2,
        memory_gb=None, instance_type_id=None, cpu_profile_id=None, disk_size_gb=None,
        vnic_profiles=[{"nic": "nic1", "vnic_profile_id": "p"}], placement=None, custom_properties=[],
        initialization=None, init_kind=None, tags={"a": "b"},
    )
    spec = LaunchSpec.of(version)
    assert spec.launch_template_id == str(version.launch_template_id) and spec.cluster_id is None
    assert spec.vnic_profiles == ({"nic": "nic1", "vnic_profile_id": "p"},) and spec.tags == {"a": "b"}
