from types import SimpleNamespace

from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from tests.conftest import (
    FakeKubernetes,
    FakeMetrics,
    FakeOVirt,
    make_controller,
    make_group,
    make_instance,
    make_rule,
    requires_db,
    run_with_db,
    settle,
)
from tests.test_api import api, group_payload, rule_payload
from tests.test_controller import load, name_vms
from tests.test_k8s import node, pod

pytestmark = requires_db


def vm_name(group, inst):
    return f"{group.naming_template}-{str(inst.id)[-6:]}"


async def k8s_group(db, count, desired=None, **kwargs):
    group = await make_group(db, desired=count if desired is None else desired, naming="vcluster-demo",
                             soft=False, kubernetes_node=True, **kwargs)
    instances = [await make_instance(db, group) for _ in range(count)]
    return group, instances


def test_scale_down_drains_an_unprotected_node_and_removes_it_once_empty():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 3)
            await make_rule(db, group, "cpu_requests", ">", 80)
            await make_rule(db, group, "cpu_requests", "<", 40)
        names = [vm_name(group, inst) for inst in instances]

        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        k8s = FakeKubernetes()
        k8s.protected = {names[0]: "local volume data-etcd-0"}
        k8s.usage = {name: (node(name, cpu="8"), [pod(f"app-{name}", cpu="1", node_name=name)]) for name in names}
        metrics = FakeMetrics({"cpu_requests": 12.5}, loads={names[0]: 1.0, names[1]: 20.0, names[2]: 5.0})
        controller = make_controller(ovirt=ovirt, metrics=metrics, k8s=k8s)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert group.desired_capacity == 2
        assert k8s.cordoned == [names[2]]
        assert [str(i.id) for i in current if i.status == "terminating"] == [str(instances[2].id)]

        k8s.pods[names[2]] = 2
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert ovirt.destroyed == [] and k8s.deleted == []

        k8s.pods[names[2]] = 0
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert ovirt.destroyed == [str(instances[2].instance_id)]
        assert k8s.deleted == [names[2]]

    run_with_db(scenario)


def test_scale_down_keeps_nodes_when_the_rest_would_be_too_full():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 2)
            await make_rule(db, group, "cpu_requests", ">", 80)
            await make_rule(db, group, "cpu_requests", "<", 90)
        names = [vm_name(group, inst) for inst in instances]

        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        k8s = FakeKubernetes()
        k8s.usage = {name: (node(name, cpu="4"), [pod(f"app-{name}", cpu="3", node_name=name)]) for name in names}
        controller = make_controller(ovirt=ovirt, metrics=FakeMetrics({"cpu_requests": 75.0}), k8s=k8s)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert group.desired_capacity == 2
        assert k8s.cordoned == []
        assert all(i.status == "up" for i in current)

    run_with_db(scenario)


def test_scale_down_waits_when_the_nodes_cannot_be_checked():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 2)
            await make_rule(db, group, "cpu_requests", "<", 40)
        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        k8s = FakeKubernetes()
        k8s.error = ConnectionError("api down")
        controller = make_controller(ovirt=ovirt, metrics=FakeMetrics({"cpu_requests": 5.0}), k8s=k8s)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert group.desired_capacity == 2
        assert all(i.status == "up" for i in current)

    run_with_db(scenario)


def test_draining_node_whose_drain_cannot_be_checked_waits_unless_its_vm_is_down():
    async def scenario():
        async with get_db() as db:
            group, _ = await k8s_group(db, 0, desired=0, min_size=0)
            running = await make_instance(db, group, status="terminating")
            stopped = await make_instance(db, group, status="terminating")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [running, stopped])
        ovirt.vms[str(stopped.instance_id)].status = "down"
        k8s = FakeKubernetes()
        k8s.error = ConnectionError("api down")
        controller = make_controller(ovirt=ovirt, k8s=k8s)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert ovirt.destroyed == [str(stopped.instance_id)]

        k8s.error = None
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert ovirt.destroyed == [str(stopped.instance_id), str(running.instance_id)]

    run_with_db(scenario)


def test_vm_size_of_the_group_is_used_for_new_vms_and_the_profile_limit():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3, cpu_max=16, ram_max=64, naming="vcluster-demo",
                                     kubernetes_node=True, vm_cpu=8, vm_ram=16)
        controller = make_controller()

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, instances = await load(group.id)
        assert group.desired_capacity == 2
        assert len(instances) == 2
        assert sorted(controller.ovirt.sizes.values()) == [(8, 16), (8, 16)]

    run_with_db(scenario)


def test_cancelled_drain_uncordons_the_node():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, naming="vcluster-demo", kubernetes_node=True)
            serving = await make_instance(db, group)
            draining = await make_instance(db, group, status="terminating")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [serving, draining])
        k8s = FakeKubernetes()
        k8s.pods[vm_name(group, draining)] = 3
        controller = make_controller(ovirt=ovirt, k8s=k8s)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert k8s.uncordoned == [vm_name(group, draining)]
        assert sorted(i.status for i in current) == ["up", "up"]

    run_with_db(scenario)


def test_deleting_vms_removes_their_nodes():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 2)
            await crud.mark_autoscaling_group_for_deletion(db, group.id)
        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        controller = make_controller(ovirt=ovirt)

        await controller.delete_group(str(group.id))
        await settle(controller)
        assert sorted(controller.k8s.deleted) == sorted(vm_name(group, inst) for inst in instances)

        async with get_db() as db:
            runners = await make_group(db, desired=1, name="runners-2")
            runner = await make_instance(db, runners)
            await crud.mark_autoscaling_group_for_deletion(db, runners.id)
        name_vms(ovirt, runners, [runner])
        await controller.delete_group(str(runners.id))
        await settle(controller)
        assert len(controller.k8s.deleted) == 2

    run_with_db(scenario)


def test_drain_requested_via_api_cordons_the_node():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 1)
        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        controller = make_controller(ovirt=ovirt)
        inst = SimpleNamespace(instance_id=instances[0].instance_id, id=instances[0].id, termination_requested="drain")

        await controller.on_termination_requested(inst, group)
        assert controller.k8s.cordoned == [vm_name(group, instances[0])]

    run_with_db(scenario)


def test_api_accepts_kubernetes_groups_and_request_rules():
    async def scenario(client):
        profile = (await client.post("/cluster_profiles", json={"cpu_max": 64, "ram_max": 256})).json()
        payload = group_payload(profile["id"], kubernetes_node=True, vm_cpu=8, vm_ram=32)
        group = (await client.post("/autoscaling_groups", json=payload)).json()
        assert (group["kubernetes_node"], group["vm_cpu"], group["vm_ram"]) == (True, 8, 32)

        bad = group_payload(profile["id"], vm_cpu=0)
        assert (await client.post("/autoscaling_groups", json=bad)).status_code == 422

        updated = (await client.put(f"/autoscaling_groups/{group['id']}", json={"vm_ram": 16})).json()
        assert (updated["kubernetes_node"], updated["vm_cpu"], updated["vm_ram"]) == (True, 8, 16)
        kept = (await client.put(f"/autoscaling_groups/{group['id']}", json={"desired_capacity": 2})).json()
        assert (kept["kubernetes_node"], kept["vm_ram"]) == (True, 16)
        cleared = (await client.put(f"/autoscaling_groups/{group['id']}", json={"vm_cpu": None, "name": None})).json()
        assert (cleared["vm_cpu"], cleared["vm_ram"], cleared["name"]) == (None, 16, group["name"])

        plain = (await client.post("/autoscaling_groups", json=group_payload(profile["id"], name="runners"))).json()
        assert (plain["kubernetes_node"], plain["vm_cpu"], plain["vm_ram"]) == (False, None, None)

        rule = await client.post("/scaling_rules", json=rule_payload(group["id"], metric_name="cpu_requests"))
        assert rule.status_code == 201
        rule = await client.post("/scaling_rules", json=rule_payload(group["id"], metric_name="disk_requests"))
        assert rule.status_code == 422

    api(scenario)
