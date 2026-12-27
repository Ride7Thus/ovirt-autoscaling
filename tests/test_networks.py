"""
The networks of groups (networks.py): vNIC profiles of the service per NIC with the security
groups of the group, new VMs on them, the ports of running VMs, a former network, the API checks.
"""
import uuid
from types import SimpleNamespace

from sqlalchemy import update

from ovirt_autoscaling.db import crud, network_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import Instance
from ovirt_autoscaling.launch import LaunchSpec
from ovirt_autoscaling.networks import networks_current, owner, profile_name, with_group_profiles
from tests.conftest import (
    FakeOVirt,
    FakeProvider,
    make_controller,
    make_group,
    requires_db,
    run_with_db,
    settle,
)
from tests.test_api_lifecycle import api

WEB, DB, MGMT, FAR = FakeOVirt.NET_WEB, FakeOVirt.NET_DB, FakeOVirt.NET_MGMT, FakeOVirt.NET_OTHER
SG_WEB, SG_SSH = FakeProvider.SG_WEB, FakeProvider.SG_SSH


def nics(network=WEB, groups=(SG_WEB, SG_SSH), nic="nic1"):
    return [{"nic": nic, "network_id": network, "security_group_ids": list(groups) if groups is not None else None}]


def test_the_version_gets_the_profiles_of_the_group():
    launch = LaunchSpec(launch_template_id="lt", version_number=1, template_id="t",
                        vnic_profiles=({"nic": "nic1", "vnic_profile_id": "a"}, {"nic": "nic2", "vnic_profile_id": "b"}))
    assert with_group_profiles(launch, {}) is launch
    assert with_group_profiles(None, {"nic1": "x"}) is None
    got = with_group_profiles(launch, {"nic1": "x", "nic3": "y"})
    assert list(got.vnic_profiles) == [{"nic": "nic2", "vnic_profile_id": "b"}, {"nic": "nic1", "vnic_profile_id": "x"},
                                       {"nic": "nic3", "vnic_profile_id": "y"}]
    assert got.group_profiles == (("nic1", "x"), ("nic3", "y"))

    assert networks_current(SimpleNamespace(vnic_profile_ids=None), {})
    assert networks_current(SimpleNamespace(vnic_profile_ids={"nic1": "x"}), {"nic1": "x"})
    assert not networks_current(SimpleNamespace(vnic_profile_ids={"nic1": "x"}), {"nic1": "y"})
    assert not networks_current(SimpleNamespace(vnic_profile_ids=None), {"nic1": "y"})

    assert profile_name("web", "id", "nic1") == "asg-web-nic1"
    assert profile_name("w" * 250, "id", "nic1") == "asg-id-nic1"


async def evaluate(controller, group):
    await controller.evaluate_and_scale(str(group.id))
    await settle(controller)


async def rows_of(group):
    async with get_db() as db:
        return await network_crud.group_profiles(db, group.id)


async def instances_of(group):
    async with get_db() as db:
        return sorted(await crud.get_instances_by_group(db, group.id), key=lambda i: i.created_at)


async def patch(group, **values):
    async with get_db() as db:
        return await crud.update_autoscaling_group(db, group.id, values)


@requires_db
def test_new_vms_go_on_the_profile_of_the_group_with_its_security_groups():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)

        profiles = controller.ovirt.vnic_profiles()
        [profile] = profiles.values()
        assert profile["name"] == "asg-web-nic1" and profile["network_id"] == WEB
        assert profile["description"] == owner(group.id)
        assert profile["security_groups"] == f"{SG_WEB},{SG_SSH}"
        # no network filter on an external network: libvirt refuses one on its OVS port
        assert profile["network_filter"] is None

        assert len(controller.ovirt.created) == 2
        for name in controller.ovirt.created:
            launch = controller.ovirt.launches[name]
            assert {"nic": "nic1", "vnic_profile_id": profile["id"]} in launch.vnic_profiles
        assert {str(v) for i in await instances_of(group) for v in i.vnic_profile_ids.values()} == {profile["id"]}

        [row] = await rows_of(group)
        assert (row.current, row.name, str(row.vnic_profile_id)) == (True, "asg-web-nic1", profile["id"])

        # nothing changes the next time
        calls = list(controller.ovirt.profile_calls)
        await evaluate(controller, group)
        assert controller.ovirt.profile_calls == calls

        # a profile with the default filter (made by an earlier build) loses it
        profile_id = profile["id"]
        profiles[profile_id]["network_filter"] = FakeOVirt.DEFAULT_FILTER
        await evaluate(controller, group)
        assert controller.ovirt.profile_calls[-1] == ("update", "asg-web-nic1", f"{SG_WEB},{SG_SSH}", "no filter")
        assert profiles[profile_id]["network_filter"] is None

    run_with_db(scenario)


@requires_db
def test_a_profile_on_an_internal_network_keeps_the_default_filter():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, name="mgmt", network_interfaces=nics(network=MGMT, groups=None))
        controller = make_controller()
        await evaluate(controller, group)
        [profile] = controller.ovirt.vnic_profiles().values()
        assert profile["network_filter"] == FakeOVirt.DEFAULT_FILTER
        calls = list(controller.ovirt.profile_calls)
        await evaluate(controller, group)
        assert controller.ovirt.profile_calls == calls

    run_with_db(scenario)


@requires_db
def test_changed_security_groups_apply_to_the_profile_and_the_running_vms():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", network_interfaces=nics(groups=(SG_WEB,)))
        controller = make_controller()
        provider: FakeProvider = controller.lb.client
        await evaluate(controller, group)
        vms = [str(i.instance_id) for i in await instances_of(group)]
        # the engine gave the ports the groups of the profile when the VMs started
        for vm in vms:
            provider.port_groups[f"port-{vm}"] = [SG_WEB]
        [row] = await rows_of(group)
        async with get_db() as db:
            await network_crud.update_profile(db, row.id, ports_security_group_ids=[SG_WEB])

        group = await patch(group, network_interfaces=nics(groups=(SG_WEB, SG_SSH)))
        await evaluate(controller, group)
        [profile] = controller.ovirt.vnic_profiles().values()
        assert profile["security_groups"] == f"{SG_WEB},{SG_SSH}"
        assert {vm: sorted(provider.port_groups[f"port-{vm}"]) for vm in vms} == {
            vm: sorted([SG_WEB, SG_SSH]) for vm in vms}
        [row] = await rows_of(group)
        assert sorted(row.ports_security_group_ids) == sorted([SG_WEB, SG_SSH])

        # done: the ports are not asked again, unless all are checked (changed at the provider by hand)
        provider.port_groups[f"port-{vms[0]}"] = [SG_WEB]
        changes = [c for c in provider.calls if c[0] == "security_groups"]
        await evaluate(controller, group)
        assert [c for c in provider.calls if c[0] == "security_groups"] == changes
        await controller.check_networks()
        assert sorted(provider.port_groups[f"port-{vms[0]}"]) == sorted([SG_WEB, SG_SSH])

    run_with_db(scenario)


@requires_db
def test_the_profile_follows_a_rename_and_a_foreign_one_stops_launches():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", network_interfaces=nics(groups=None))
        controller = make_controller()
        await evaluate(controller, group)
        [profile] = controller.ovirt.vnic_profiles().values()
        assert profile["security_groups"] is None      # the default group of the provider

        group = await patch(group, name="shop")
        await evaluate(controller, group)
        assert profile["id"] in controller.ovirt.vnic_profiles()
        assert controller.ovirt.vnic_profiles()[profile["id"]]["name"] == "asg-shop-nic1"
        assert (await rows_of(group))[0].name == "asg-shop-nic1"

        # someone else's profile of the name of a new group: no VM is launched
        await controller.ovirt.add_vnic_profile(DB, "asg-api-nic1", "made by hand", None, True)
        async with get_db() as db:
            other = await make_group(db, desired=1, name="api", network_interfaces=nics(network=DB, groups=None))
        await evaluate(controller, other)
        assert not await instances_of(other)
        assert any("not the group's" in e for e in controller.ovirt.events)

    run_with_db(scenario)


@requires_db
def test_a_new_network_gets_a_new_profile_the_former_one_goes_with_its_vms():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)
        [old] = controller.ovirt.vnic_profiles().values()
        [first] = await instances_of(group)
        controller.ovirt.profiles_in_use.add(old["id"])

        group = await patch(group, network_interfaces=nics(network=DB))
        await evaluate(controller, group)
        new = next(p for p in controller.ovirt.vnic_profiles().values() if p["network_id"] == DB)
        assert new["name"] == "asg-web-nic1"
        rows = await rows_of(group)
        assert [(str(r.network_id), r.current) for r in rows] == [(DB, True), (WEB, False)]
        # the VM is on the former network: not current, the next instance refresh replaces it
        assert not networks_current(first, controller._group_profiles[str(group.id)])

        # used: it stays (also when the engine would let it go: the VM of the group is on it)
        await controller.check_networks()
        assert old["id"] in controller.ovirt.vnic_profiles()
        async with get_db() as db:
            await crud.delete_instance(db, first.instance_id)
        controller.ovirt.profiles_in_use.discard(old["id"])
        await controller.check_networks()
        assert old["id"] not in controller.ovirt.vnic_profiles() and new["id"] in controller.ovirt.vnic_profiles()
        assert [str(r.network_id) for r in await rows_of(group)] == [DB]

    run_with_db(scenario)


@requires_db
def test_back_on_a_former_network_its_profile_is_current_again():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)
        [old] = controller.ovirt.vnic_profiles().values()
        [first] = await instances_of(group)
        [old_row] = await rows_of(group)
        controller.ovirt.profiles_in_use.add(old["id"])

        group = await patch(group, network_interfaces=nics(network=DB))
        await evaluate(controller, group)
        new = next(p for p in controller.ovirt.vnic_profiles().values() if p["network_id"] == DB)

        group = await patch(group, network_interfaces=nics(groups=(SG_WEB,)))
        await evaluate(controller, group)
        rows = await rows_of(group)
        assert [(r.id, str(r.network_id), r.current) for r in rows] == [(old_row.id, WEB, True), (rows[1].id, DB, False)]
        assert controller._group_profiles[str(group.id)] == {"nic1": old["id"]}
        assert controller.ovirt.vnic_profiles()[old["id"]]["security_groups"] == SG_WEB
        assert networks_current(first, controller._group_profiles[str(group.id)])

        await controller.check_networks()
        assert new["id"] not in controller.ovirt.vnic_profiles() and old["id"] in controller.ovirt.vnic_profiles()
        assert [str(r.network_id) for r in await rows_of(group)] == [WEB]

    run_with_db(scenario)


@requires_db
def test_a_profile_found_by_name_gets_the_security_groups_and_a_second_row_goes():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)
        [profile] = controller.ovirt.vnic_profiles().values()
        # the row of the group is lost: the profile is found by its name and gets what the group says
        [row] = await rows_of(group)
        async with get_db() as db:
            await network_crud.delete_profile(db, row.id)
        group = await patch(group, network_interfaces=nics(groups=(SG_SSH,)))
        await evaluate(controller, group)
        assert controller.ovirt.vnic_profiles()[profile["id"]]["security_groups"] == SG_SSH
        assert controller.ovirt.profile_calls[-1] == ("update", "asg-web-nic1", SG_SSH)
        [row] = await rows_of(group)
        assert (row.current, str(row.vnic_profile_id)) == (True, profile["id"])

        # a second, former row of the profile (kept by a version before this one) goes, the profile stays
        async with get_db() as db:
            second = await network_crud.add_profile(db, group.id, "nic1", WEB, [SG_WEB])
            await network_crud.update_profile(db, second.id, current=False, vnic_profile_id=profile["id"])
        assert len(await rows_of(group)) == 2
        await controller.check_networks()
        assert profile["id"] in controller.ovirt.vnic_profiles()
        assert [(r.current, str(r.vnic_profile_id)) for r in await rows_of(group)] == [(True, profile["id"])]

    run_with_db(scenario)


@requires_db
def test_the_profiles_of_a_deleted_group_are_removed_once_no_vm_uses_them():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)
        [profile] = controller.ovirt.vnic_profiles().values()
        # a detached VM still uses it: the engine refuses
        controller.ovirt.profiles_in_use.add(profile["id"])
        async with get_db() as db:
            await crud.mark_autoscaling_group_for_deletion(db, group.id)
        await controller.delete_group(str(group.id))
        await settle(controller)
        await controller.delete_group(str(group.id))
        assert profile["id"] in controller.ovirt.vnic_profiles()
        assert len(await rows_of(group)) == 1

        controller.ovirt.profiles_in_use.clear()
        await controller.check_networks()
        assert controller.ovirt.vnic_profiles() == {} and await rows_of(group) == []

    run_with_db(scenario)


@requires_db
def test_instances_on_a_former_network_do_not_match_in_an_instance_refresh():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", network_interfaces=nics())
        controller = make_controller()
        await evaluate(controller, group)
        mapping = controller._group_profiles[str(group.id)]
        instances = await instances_of(group)
        # one of them still has the profile of a former network
        async with get_db() as db:
            await db.execute(update(Instance).where(Instance.id == instances[0].id)
                             .values(vnic_profile_ids={"nic1": str(uuid.uuid4())}))
            await db.commit()
        instances = await instances_of(group)
        assert [networks_current(i, mapping) for i in instances] == [False, True]

    run_with_db(scenario)


# ---- API ----

async def api_group(client, **values):
    async with get_db() as db:
        lt_group = await make_group(db, desired=0, name=f"base-{uuid.uuid4().hex[:6]}")
    body = {"name": "web", "launch_template_id": str(lt_group.launch_template_id),
            "cluster_configuration_profile_id": str(lt_group.cluster_configuration_profile_id),
            "min_size": 0, "max_size": 2, "desired_capacity": 0, "naming_template": "web"}
    body.update(values)
    return await client.post("/groups", json=body)


@requires_db
def test_the_api_checks_the_networks_of_a_group(monkeypatch):
    async def scenario(client, controller):
        ovirt: FakeOVirt = controller.ovirt
        provider: FakeProvider = controller.lb.client

        async def refused(status, interfaces, text):
            resp = await api_group(client, network_interfaces=interfaces)
            assert resp.status_code == status, resp.text
            assert text in str(resp.json()["detail"]), resp.json()

        await refused(422, nics(network=str(uuid.uuid4())), "does not exist")
        await refused(422, nics(network=FAR), "is not attached to the cluster")
        await refused(422, nics(network=MGMT), "need an external network")
        await refused(422, nics(groups=(str(uuid.uuid4()),)), "does not exist at ovirt-provider-ovn")
        await refused(422, nics(groups=()), "at least 1")
        await refused(422, nics() + nics(network=DB), "every NIC may be given once")
        await refused(422, nics(groups=(SG_WEB, SG_WEB)), "every security group may be given once")
        provider.network_names = {"ovn-web": False}
        await refused(422, nics(), "has no port security")
        provider.network_names = {}
        await refused(422, nics(), "has 0 networks named ovn-web")
        provider.network_names = FakeProvider.network_names
        provider.down = True
        await refused(502, nics(), "could not be asked")
        provider.down = False
        await ovirt.add_vnic_profile(WEB, "asg-web-nic1", "made by hand", None, True)
        await refused(409, nics(), "not the group's")
        ovirt.vnic_profiles().clear()

        # without security groups: any network of the cluster
        resp = await api_group(client, network_interfaces=nics(network=MGMT, groups=None))
        assert resp.status_code == 201, resp.text
        group = resp.json()
        assert group["network_interfaces"] == nics(network=MGMT, groups=None)

        resp = await client.patch(f"/groups/{group['id']}", json={"network_interfaces": nics()})
        assert resp.status_code == 200, resp.text
        assert resp.json()["network_interfaces"] == nics()
        # its own profile has the name: fine
        await controller.evaluate_and_scale(group["id"])
        assert (await client.patch(f"/groups/{group['id']}", json={"min_size": 0})).status_code == 200
        assert (await client.patch(f"/groups/{group['id']}", json={"name": "web"})).status_code == 200
        # a rename onto a name taken on the network
        await ovirt.add_vnic_profile(WEB, "asg-shop-nic1", "made by hand", None, True)
        assert (await client.patch(f"/groups/{group['id']}", json={"name": "shop"})).status_code == 409

        listed = (await client.get(f"/groups/{group['id']}/vnic-profiles")).json()
        assert [(p["nic"], p["name"], p["current"], p["instances"]) for p in listed] == [
            ("nic1", "asg-web-nic1", True, 0)]
        assert sorted(listed[0]["security_group_ids"]) == sorted([SG_WEB, SG_SSH])
        assert (await client.get(f"/groups/{uuid.uuid4()}/vnic-profiles")).status_code == 404

        # [] goes back to the profiles of the launch template
        resp = await client.patch(f"/groups/{group['id']}", json={"network_interfaces": []})
        assert resp.status_code == 200 and resp.json()["network_interfaces"] == []

    api(scenario, monkeypatch)
