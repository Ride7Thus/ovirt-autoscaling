"""
The affinity groups of autoscaling groups (affinity.py): the one the service keeps, existing
ones, and what happens when a hard rule leaves no host for a VM (it waits, an instance to be
replaced makes way).
"""
import asyncio
import uuid
from types import SimpleNamespace

import ovirtsdk4 as sdk
import pytest
from sqlalchemy import update

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.affinity import affinity_name, former_name, with_group_affinity
from ovirt_autoscaling.controller import policy
from ovirt_autoscaling.controller.scaling import gives_room
from ovirt_autoscaling.db import affinity_crud, crud, lb_crud, refresh_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import Instance
from ovirt_autoscaling.db.types import db_ago
from ovirt_autoscaling.launch import LaunchSpec
from ovirt_autoscaling.networks import owner
from ovirt_autoscaling.ovirt import OVirtClient, no_suitable_host
from tests.conftest import (
    AFFINITY_REFUSAL,
    FakeClock,
    FakeMetrics,
    FakeOVirt,
    make_controller,
    make_group,
    make_launch_template,
    make_rule,
    requires_db,
    run_with_db,
    settle,
)
from tests.test_api_lifecycle import api
from tests.test_networks import api_group, evaluate, instances_of, patch
from tests.test_refresh import begin, refresh_of

CLUSTER = "c1000000-0000-4000-8000-000000000001"
CLUSTER2 = "c1000000-0000-4000-8000-000000000002"
SPREAD = {"rule": "spread"}
HARD = {"rule": "spread", "enforcing": True}
NO_MEMORY = ("There is no host that satisfies current scheduling constraints. See below for details:, The host h1 did "
             "not satisfy internal filter Memory because its available memory is too low (100 MB) to run the VM.")
NO_HOST_UP = "There are no hosts to use. Check that the cluster contains at least one host in Up state."


def controller_with(hosts=100, **kwargs):
    ovirt = FakeOVirt()
    ovirt.specs["cluster_id"] = CLUSTER
    ovirt.hosts = hosts
    controller = make_controller(ovirt=ovirt, clock=FakeClock(), **kwargs)
    controller.placement_retry_delay = controller.placement_retry_max = 0.05
    return controller


def pauses_of(controller) -> list:
    """The pauses between the starts of the VMs that wait for a host"""
    pauses, pause = [], controller._placement_news

    async def recorded(gid, timeout):
        pauses.append(timeout)
        return await pause(gid, timeout)

    controller._placement_news = recorded
    return pauses


async def rows_of(group):
    async with get_db() as db:
        return await affinity_crud.group_rows(db, group.id)


async def until(condition, timeout=5):
    """Wait for a background task that does not end by itself (settle() would never return)"""
    async with asyncio.timeout(timeout):
        while not await condition():
            await asyncio.sleep(0.01)


async def run_cycle(controller, group):
    """One evaluation, and the background work but the launches that wait for a host"""
    await controller.evaluate_and_scale(str(group.id))

    async def quiet():
        waiting = {str(i.instance_id) for i in await instances_of(group) if i.placement_reason}
        waits = {t for iid, t in controller._bring_ups.items() if iid in waiting}
        return all(t.done() or t in waits for t in controller._tasks)

    await until(quiet)
    await controller.notifier.drain()


async def cycles_until(controller, group, serving, waiting=0, created=None):
    """Evaluations until so many instances are in service and wait, and there are no others"""
    async def done():
        await run_cycle(controller, group)
        now = await instances_of(group)
        return ((len(in_service(now)), len([i for i in now if i.placement_reason]), len(now))
                == (serving, waiting, serving + waiting) and created in (None, len(controller.ovirt.created)))

    await until(done, timeout=20)


async def one_waiting_event(controller):
    """Wait for the oVirt event of the group whose VMs wait; it is sent after placement_reason is stored"""
    async def sent():
        await controller.notifier.drain()
        return any("waits for one" in e for e in controller.ovirt.events)

    await until(sent)
    assert sum("waits for one" in e for e in controller.ovirt.events) == 1


async def stop(controller):
    await controller._cancel_background_work()


def members(controller, name) -> set[str]:
    return next(g["members"] for g in controller.ovirt.affinity_groups.values() if g["name"] == name)


def in_service(instances):
    return [i for i in instances if i.lifecycle_state == lifecycle.IN_SERVICE]


# ---- names, the refusal of the engine ----

def test_names():
    assert affinity_name("web", "id") == "asg-web"
    assert affinity_name("веб_1.2", "id") == "asg-веб_1.2"
    assert affinity_name("my web", "id") == "asg-my-web-id"     # a space is not for the engine
    long = affinity_name("w" * 255, uuid.uuid4())
    assert len(long) <= 255 and long != affinity_name("w" * 255, uuid.uuid4())
    assert former_name("asg-web", "0123456789") == "asg-web-01234567"

    launch = LaunchSpec(launch_template_id="lt", version_number=1, template_id="t")
    assert with_group_affinity(launch, {}) is launch
    assert with_group_affinity(None, {"a": set()}) is None
    assert with_group_affinity(launch, {"b": set(), "a": set()}).group_affinity == ("a", "b")


def test_the_refusal_of_the_scheduler_is_told_from_other_errors():
    refusal = no_suitable_host(sdk.Error(AFFINITY_REFUSAL, 409))
    assert refusal.affinity

    fault = SimpleNamespace(detail="[Cannot run VM. There is no host that satisfies current scheduling constraints. "
                                   "See below for details:, The host h1 did not satisfy internal filter Memory "
                                   "because its available memory is too low (100 MB) to run the VM.]")
    refusal = no_suitable_host(sdk.Error("Fault detail is " + fault.detail, 409, fault))
    assert not refusal.affinity
    assert str(refusal).startswith("Cannot run VM.") and str(refusal).endswith("to run the VM.")

    assert not no_suitable_host(sdk.Error("[There are no hosts to use. Check that the cluster ...]", 409)).affinity
    assert no_suitable_host(sdk.Error("[Cannot run VM. VM is locked.]", 409)) is None
    assert no_suitable_host(RuntimeError(AFFINITY_REFUSAL)) is None


def test_start_vm_raises_the_refusal(monkeypatch):
    client = OVirtClient()

    async def get_vm(ovirt_id):
        return SimpleNamespace(status="down")

    async def start(fn, *args, retry=True):
        raise sdk.Error(AFFINITY_REFUSAL, 409)

    monkeypatch.setattr(client, "get_vm", get_vm)
    monkeypatch.setattr(client, "_run", start)
    with pytest.raises(Exception, match="VmAffinityGroups"):
        asyncio.run(client.start_vm("vm-1", "[g:vm]"))


def test_a_waiting_instance_is_given_up_first():
    def inst(name, age, reason=None):
        return SimpleNamespace(name=name, created_at=policy.EPOCH.replace(year=2026, month=age), launch_template_id=None,
                               launch_template_version=None, lifecycle_state="Pending", placement_reason=reason)

    order = policy.launching_order([inst("new", 9), inst("waits", 1, "no host"), inst("old", 2)])
    assert [i.name for i in order] == ["waits", "new", "old"]


# ---- the affinity group of the service ----

@requires_db
def test_the_service_keeps_an_affinity_group_for_the_group():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity=SPREAD)
        controller = controller_with()
        ovirt = controller.ovirt
        await evaluate(controller, group)

        [own] = ovirt.affinity_groups.values()
        assert (own["name"], own["cluster_id"], own["positive"], own["enforcing"]) == ("asg-web", CLUSTER, False, False)
        assert own["description"] == owner(group.id)
        ids = {str(i.instance_id) for i in await instances_of(group)}
        assert len(ids) == 2 and own["members"] == ids
        assert all(i.affinity_group_ids == [own["id"]] for i in await instances_of(group))
        # before their first start
        assert all(launch.group_affinity == (own["id"],) for _, launch, _ in ovirt.prepared)

        calls = list(ovirt.affinity_calls)
        await evaluate(controller, group)
        assert ovirt.affinity_calls == calls == [("add", "asg-web", (False, False))]

        # changed by hand: set right again, a stranger leaves it, a VM of the group comes back
        kept, lost = sorted(ids)
        own.update(enforcing=True, name="renamed", members={kept, "stranger"})
        await evaluate(controller, group)
        assert (own["name"], own["enforcing"], own["members"]) == ("asg-web", False, ids)

        # removed by hand: made again with the VMs in it
        ovirt.affinity_groups.clear()
        await evaluate(controller, group)
        [own] = ovirt.affinity_groups.values()
        assert own["members"] == ids
        assert all(i.affinity_group_ids == [own["id"]] for i in await instances_of(group))

        # the rule changes in place, a rename of the group renames it
        await patch(group, affinity={"rule": "together", "enforcing": True}, name="shop")
        await evaluate(controller, group)
        assert (own["name"], own["positive"], own["enforcing"]) == ("asg-shop", True, True)
        assert len(ovirt.affinity_groups) == 1

        # no affinity: it is removed
        await patch(group, affinity=None)
        await evaluate(controller, group)
        assert ovirt.affinity_groups == {} and await rows_of(group) == []
        assert all(i.affinity_group_ids is None for i in await instances_of(group))

    run_with_db(scenario)


@requires_db
def test_a_foreign_affinity_group_of_the_name_stops_launches():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", affinity=SPREAD)
        controller = controller_with()
        foreign = controller.ovirt.add_group("asg-web", CLUSTER, description="made by hand")
        await evaluate(controller, group)
        assert controller.ovirt.created == []
        assert any("not the group's" in e for e in controller.ovirt.events)
        assert controller.ovirt.affinity_groups[foreign]["description"] == "made by hand"

        controller.ovirt.affinity_groups[foreign]["name"] = "mine"
        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 1

    run_with_db(scenario)


@requires_db
def test_an_affinity_group_made_before_the_request_failed_is_found():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, min_size=0, name="web", affinity=HARD)
        controller = controller_with()
        add = controller.ovirt.add_affinity_group

        async def add_and_fail(*args):
            await add(*args)
            raise sdk.Error("Failed to read response")

        controller.ovirt.add_affinity_group = add_and_fail
        await evaluate(controller, group)
        [own] = controller.ovirt.affinity_groups.values()
        [row] = await rows_of(group)
        assert str(row.affinity_group_id) == own["id"]

    run_with_db(scenario)


@requires_db
def test_another_cluster_gets_another_affinity_group_the_former_goes_with_its_vms():
    async def scenario():
        async with get_db() as db:
            lt = await make_launch_template(db, cluster_id=CLUSTER)
            await crud.create_launch_template_version(
                db, lt.id, {"template_id": uuid.uuid4(), "cluster_id": uuid.UUID(CLUSTER2)}, None)
            group = await make_group(db, desired=1, name="web", launch_template=lt, version="1", affinity=SPREAD)
        controller = controller_with()
        ovirt = controller.ovirt
        await evaluate(controller, group)
        [old] = await instances_of(group)
        [former] = ovirt.affinity_groups.values()

        await patch(group, launch_template_version="2", desired_capacity=2)
        await evaluate(controller, group)
        names = {g["cluster_id"]: g["name"] for g in ovirt.affinity_groups.values()}
        assert names[CLUSTER2] == "asg-web" and names[CLUSTER].startswith("asg-web-")
        assert former["members"] == {str(old.instance_id)}     # its VM stays in it
        new = next(i for i in await instances_of(group) if i.instance_id != old.instance_id)
        assert members(controller, "asg-web") == {str(new.instance_id)}

        # back again: the former one is current, nothing is made
        await patch(group, launch_template_version="1")
        await evaluate(controller, group)
        names = {g["cluster_id"]: g["name"] for g in ovirt.affinity_groups.values()}
        assert names[CLUSTER] == "asg-web" and names[CLUSTER2].startswith("asg-web-") and len(names) == 2

        # its last VM gone, the other one is removed
        async with get_db() as db:
            await crud.delete_instance(db, new.instance_id)
        await patch(group, desired_capacity=1)
        await evaluate(controller, group)
        assert [g["cluster_id"] for g in ovirt.affinity_groups.values()] == [CLUSTER]

    run_with_db(scenario)


@requires_db
def test_the_affinity_group_of_a_deleted_group_is_removed():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, name="web", affinity=SPREAD)
        controller = controller_with()
        await evaluate(controller, group)
        async with get_db() as db:
            await crud.mark_autoscaling_group_for_deletion(db, group.id)
        for _ in range(5):
            await controller.delete_group(str(group.id))
            await settle(controller)
        async with get_db() as db:
            assert await crud.get_autoscaling_group(db, group.id) is None
        assert controller.ovirt.affinity_groups == {} and await rows_of(group) == []

    run_with_db(scenario)


# ---- existing affinity groups ----

@requires_db
def test_existing_affinity_groups_get_the_vms_of_the_group_and_nothing_else_changes():
    async def scenario():
        controller = controller_with()
        ovirt = controller.ovirt
        first = ovirt.add_group("masters", CLUSTER, members={"other-vm"})
        second = ovirt.add_group("near-storage", CLUSTER, positive=True)
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity={"affinity_group_ids": [first]})
        await evaluate(controller, group)
        one, two = [str(i.instance_id) for i in await instances_of(group)]
        assert ovirt.affinity_groups[first]["members"] == {"other-vm", one, two}
        assert ovirt.affinity_calls == [] and await rows_of(group) == []

        # taken out by hand: back; another setting applies to the running VMs at once
        ovirt.affinity_groups[first]["members"].discard(one)
        await evaluate(controller, group)
        assert one in ovirt.affinity_groups[first]["members"]
        await patch(group, affinity={"affinity_group_ids": [second]})
        await evaluate(controller, group)
        assert ovirt.affinity_groups[first]["members"] == {"other-vm"}
        assert ovirt.affinity_groups[second]["members"] == {one, two}

        # a detached VM leaves it
        async with get_db() as db:
            await db.execute(update(Instance).where(Instance.instance_id == uuid.UUID(one)).values(
                status=lifecycle.DETACHING_STATUS, lifecycle_state=lifecycle.DETACHING))
            await db.commit()
        await patch(group, desired_capacity=1)
        await evaluate(controller, group)
        assert ovirt.affinity_groups[second]["members"] == {two}
        assert [str(i.instance_id) for i in await instances_of(group)] == [two] and one in ovirt.vms

        # one that is gone: no VM is launched without its rule
        del ovirt.affinity_groups[second]
        await patch(group, desired_capacity=2)
        await evaluate(controller, group)
        assert len(ovirt.created) == 2
        assert any("has no affinity group" in e for e in ovirt.events)

    run_with_db(scenario)


@requires_db
def test_the_affinity_groups_of_the_launch_template_stay():
    async def scenario():
        controller = controller_with()
        both = controller.ovirt.add_group("both", CLUSTER)
        async with get_db() as db:
            lt = await make_launch_template(db, placement={"affinity_group_ids": [both]})
            group = await make_group(db, desired=1, name="web", launch_template=lt,
                                     affinity={"affinity_group_ids": [both]})
        await evaluate(controller, group)
        [inst] = await instances_of(group)
        await patch(group, affinity=None)
        await evaluate(controller, group)
        assert controller.ovirt.affinity_groups[both]["members"] == {str(inst.instance_id)}
        assert (await instances_of(group))[0].affinity_group_ids is None

    run_with_db(scenario)


# ---- no host for a VM ----

@requires_db
def test_a_vm_without_a_host_waits_for_one():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity=HARD)
        controller = controller_with(hosts=2)
        ovirt = controller.ovirt
        controller.start_retries, controller.start_delay = 2, 0
        await run_cycle(controller, group)
        assert len(in_service(await instances_of(group))) == 2

        await patch(group, desired_capacity=4)
        ovirt.hosts = 2
        await run_cycle(controller, group)
        waiting = [i for i in await instances_of(group) if i.placement_reason]
        assert len(ovirt.created) == 4 and len(waiting) == 2
        assert all("VmAffinityGroups" in i.placement_reason and i.lifecycle_state == lifecycle.PENDING for i in waiting)
        # one event for the group, not one per VM and attempt
        await one_waiting_event(controller)
        await controller.evaluate_and_scale(str(group.id))
        assert controller.group_stats[str(group.id)]["instances"]["waiting_for_host"] == 2
        assert controller.group_stats[str(group.id)]["oldest_launch"] is None

        # nobody takes it for stuck, the capacity stays and no other VM is created
        async with get_db() as db:
            await db.execute(update(Instance).where(Instance.instance_id.in_([i.instance_id for i in waiting])).values(
                created_at=db_ago(600), placement_changed_at=db_ago(600)))
            await db.commit()
        await controller.cleanup_failed_instances()
        await patch(group, desired_capacity=5)
        await run_cycle(controller, group)
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 5
        assert len(ovirt.created) == 4 and ovirt.destroyed == []

        # hosts come: both start, then the missing one is created
        ovirt.hosts = 5
        await settle(controller)
        assert len(in_service(await instances_of(group))) == 4
        assert not any(i.placement_reason for i in await instances_of(group))
        async with get_db() as db:
            # the time it has to be provisioned began again when it got its host
            assert await crud.get_stuck_instances(db, 10, 10) == []
        await evaluate(controller, group)
        assert len(in_service(await instances_of(group))) == 5

    run_with_db(scenario)


@requires_db
def test_a_waiting_vm_is_started_less_and_less_often():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity=HARD)
        controller = controller_with(hosts=1)
        pauses = pauses_of(controller)
        controller.placement_retry_delay, controller.placement_retry_max = 0.01, 0.05
        await run_cycle(controller, group)

        async def five():
            return len(pauses) >= 5

        await until(five)
        assert pauses[:5] == [0.01, 0.02, 0.04, 0.05, 0.05]
        await stop(controller)

    run_with_db(scenario)


@requires_db
@pytest.mark.parametrize("change", ["host", "instance", "setting"])
def test_a_waiting_vm_is_started_at_once_when_something_changes(change):
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity=HARD)
        controller = controller_with(hosts=1)
        pauses = pauses_of(controller)
        controller.placement_retry_delay = controller.placement_retry_max = 60
        await run_cycle(controller, group)
        for _ in range(3):  # the engine logs an error for every start it refuses
            await run_cycle(controller, group)
        assert len(pauses) == 1
        [waiting] = [i.instance_id for i in await instances_of(group) if i.placement_reason]

        if change == "host":
            controller.ovirt.hosts = 2
        elif change == "setting":
            await patch(group, affinity=SPREAD)
        else:
            [serving] = [i.instance_id for i in in_service(await instances_of(group))]
            async with get_db() as db:
                await crud.delete_instance(db, serving)
            del controller.ovirt.vms[str(serving)]

        async def found():
            await run_cycle(controller, group)
            return waiting in [i.instance_id for i in in_service(await instances_of(group))]

        await until(found)
        await stop(controller)

    run_with_db(scenario)


@requires_db
def test_a_soft_rule_does_not_make_a_vm_wait():
    async def scenario():
        async with get_db() as db:
            soft = await make_group(db, desired=3, name="soft", affinity=SPREAD)
        controller = controller_with(hosts=1)
        await evaluate(controller, soft)
        assert len(in_service(await instances_of(soft))) == 3

    run_with_db(scenario)


@requires_db
@pytest.mark.parametrize("refusal", [NO_MEMORY, NO_HOST_UP])
def test_a_cluster_without_room_or_hosts_makes_a_vm_wait(refusal):
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3, name="full")
        controller = controller_with()
        controller.start_retries, controller.start_delay = 2, 0
        ovirt = controller.ovirt
        ovirt.refusal = refusal
        for _ in range(3):
            await run_cycle(controller, group)
        waiting = await instances_of(group)
        assert len(waiting) == len(ovirt.created) == 3 and ovirt.destroyed == []
        assert all(i.placement_reason in refusal and i.lifecycle_state == lifecycle.PENDING for i in waiting)
        assert {i.status for i in waiting} == {"down"}  # the status stored at the creation is 'image_locked'
        await one_waiting_event(controller)

        ovirt.refusal = None
        await settle(controller)
        assert len(in_service(await instances_of(group))) == len(ovirt.created) == 3

    run_with_db(scenario)


@requires_db
def test_a_waiting_vm_goes_when_the_group_launches_another_version():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db, "big")
            group = await make_group(db, desired=1, name="full", launch_template=template)
        controller = controller_with()
        controller.ovirt.refusal = NO_MEMORY
        await run_cycle(controller, group)
        [big] = await instances_of(group)
        async with get_db() as db:
            await crud.create_launch_template_version(db, template.id, {"template_id": uuid.uuid4(), "memory_gb": 1}, None)
        await patch(group, launch_template_version="2")
        await cycles_until(controller, group, serving=0, waiting=1, created=2)
        [small] = await instances_of(group)
        assert small.launch_template_version == 2 and controller.ovirt.destroyed == [str(big.instance_id)]
        await stop(controller)

    run_with_db(scenario)


@requires_db
def test_a_version_too_big_for_the_hosts_fails_the_refresh():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", grace=0)
        controller = controller_with()
        controller.start_retries, controller.start_delay = 2, 0
        await run_cycle(controller, group)
        controller.ovirt.refusal = NO_MEMORY
        refresh = await begin(group, min_healthy_percentage=100, max_healthy_percentage=150, instance_warmup=0)
        for _ in range(4):
            controller.clock.advance(60)
            await run_cycle(controller, group)
        assert (await refresh_of(refresh)).status == lifecycle.REFRESH_FAILED
        assert len(in_service(await instances_of(group))) == 2
        await stop(controller)

    run_with_db(scenario)


@requires_db
@pytest.mark.parametrize("refusal, leaves", [(NO_MEMORY, True), (NO_HOST_UP, False)])
def test_an_unhealthy_instance_leaves_first_only_when_that_makes_room(refusal, leaves):
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", grace=0, maintenance=(100, 200))
        controller = controller_with()
        await run_cycle(controller, group)
        sick = (await instances_of(group))[0]
        async with get_db() as db:
            await lb_crud.mark_unhealthy(db, sick.instance_id, "test")
        controller.ovirt.refusal = refusal
        for _ in range(4):
            await run_cycle(controller, group)
        assert controller.ovirt.destroyed == ([str(sick.instance_id)] if leaves else [])
        assert len(controller.ovirt.created) == 3
        await one_waiting_event(controller)
        await stop(controller)

    run_with_db(scenario)


def test_a_healthy_instance_is_given_up_for_an_affinity_rule_only():
    healthy, sick = (SimpleNamespace(health_status=s) for s in (lifecycle.HEALTHY, lifecycle.UNHEALTHY))
    assert gives_room(healthy, AFFINITY_REFUSAL) and gives_room(sick, AFFINITY_REFUSAL)
    assert gives_room(sick, NO_MEMORY) and not gives_room(healthy, NO_MEMORY)
    assert not gives_room(sick, NO_HOST_UP) and not gives_room(healthy, NO_HOST_UP)


@requires_db
def test_a_waiting_instance_goes_on_waiting_after_a_restart_and_goes_first():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, name="web", affinity=HARD)
        controller = controller_with(hosts=1)
        await run_cycle(controller, group)
        await stop(controller)

        resumed = make_controller(ovirt=controller.ovirt, clock=FakeClock(), metrics=FakeMetrics({"cpu": 99}))
        resumed.placement_retry_delay = 0.01
        await resumed.recover_inflight_instances()
        [waiting] = [i for i in await instances_of(group) if i.placement_reason]
        await asyncio.sleep(0.05)
        assert str(waiting.instance_id) in resumed._bring_ups

        # the rules ask for more: it would wait too
        async with get_db() as db:
            await make_rule(db, group)
        await run_cycle(resumed, group)
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 2

        # fewer: the one that waits goes
        await patch(group, desired_capacity=1)
        await resumed.evaluate_and_scale(str(group.id))
        await settle(resumed)
        assert resumed.ovirt.destroyed == [str(waiting.instance_id)]
        assert len(in_service(await instances_of(group))) == 1

    run_with_db(scenario)


@requires_db
def test_the_rules_scale_in_while_an_instance_waits():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3, name="web", affinity=HARD)
            await make_rule(db, group, op="<", threshold=20)
        controller = controller_with(hosts=2, metrics=FakeMetrics({"cpu": 5}))
        controller.down_cooldown_factor = 0
        await run_cycle(controller, group)
        [waiting] = [i for i in await instances_of(group) if i.placement_reason]
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == [str(waiting.instance_id)]
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 2

    run_with_db(scenario)


# ---- replacements without a free host ----

async def group_on_all_hosts(controller, desired=3, **kwargs):
    async with get_db() as db:
        group = await make_group(db, desired=desired, name="masters", affinity=HARD, grace=0, **kwargs)
    controller.ovirt.hosts = desired
    await run_cycle(controller, group)
    assert len(in_service(await instances_of(group))) == desired
    return group


@requires_db
def test_an_unhealthy_instance_makes_way_for_its_replacement():
    async def scenario():
        controller = controller_with()
        group = await group_on_all_hosts(controller, maintenance=(100, 200))
        sick = (await instances_of(group))[0]
        async with get_db() as db:
            await lb_crud.mark_unhealthy(db, sick.instance_id, "test")
        await run_cycle(controller, group)
        # its replacement was launched first and found no host. The instance makes way in this cycle
        # already if the refusal came before the state was read again, in the next one otherwise
        assert len(controller.ovirt.created) == 4

        await cycles_until(controller, group, serving=3, created=4)
        assert controller.ovirt.destroyed == [str(sick.instance_id)]
        assert any("is terminated first" in e for e in controller.ovirt.events)
        assert not any("waits for one" in e for e in controller.ovirt.events)

    run_with_db(scenario)


@requires_db
def test_an_unhealthy_instance_gives_its_host_to_the_one_that_waits():
    async def scenario():
        controller = controller_with()
        group = await group_on_all_hosts(controller, desired=2, maintenance=(100, 200))
        await patch(group, desired_capacity=3)
        await run_cycle(controller, group)
        sick = (await instances_of(group))[0]
        async with get_db() as db:
            await lb_crud.mark_unhealthy(db, sick.instance_id, "test")
        # the one that waited runs on its host, the one created for the gap waits now
        await cycles_until(controller, group, serving=2, waiting=1, created=4)
        assert controller.ovirt.destroyed == [str(sick.instance_id)]
        await stop(controller)

    run_with_db(scenario)


@requires_db
def test_an_instance_refresh_on_all_hosts_replaces_one_after_another():
    async def scenario():
        controller = controller_with()
        group = await group_on_all_hosts(controller)
        old = {str(i.instance_id) for i in await instances_of(group)}
        await begin(group, min_healthy_percentage=100, max_healthy_percentage=200, instance_warmup=0)
        left = []  # the VMs running right after each deletion
        destroy = controller.ovirt.destroy_vm

        async def destroy_and_count(*args, **kwargs):
            done = await destroy(*args, **kwargs)
            left.append(sum(vm.status == "up" for vm in controller.ovirt.vms.values()))
            return done

        controller.ovirt.destroy_vm = destroy_and_count
        for _ in range(40):
            controller.clock.advance(60)
            await run_cycle(controller, group)
            async with get_db() as db:
                if await refresh_crud.active_refresh(db, group.id) is None:
                    break
        else:
            raise AssertionError("the refresh did not end")
        await cycles_until(controller, group, serving=3)
        assert not old & {str(i.instance_id) for i in await instances_of(group)}
        assert set(controller.ovirt.destroyed) == old
        assert left == [2, 2, 2]     # never two at once: etcd of three masters keeps its quorum

    run_with_db(scenario)


# ---- API ----

@requires_db
def test_the_api_checks_the_affinity_of_a_group(monkeypatch):
    async def scenario(client, controller):
        ovirt = controller.ovirt

        async def refused(status, affinity, text):
            resp = await api_group(client, affinity=affinity)
            assert resp.status_code == status, resp.text
            assert text in str(resp.json()["detail"]), resp.json()

        mine = ovirt.add_group("masters", CLUSTER, enforcing=True)
        far = ovirt.add_group("far", CLUSTER2)
        await refused(422, {}, "either rule or affinity_group_ids")
        await refused(422, {"rule": "spread", "affinity_group_ids": [mine]}, "either rule or affinity_group_ids")
        await refused(422, {"enforcing": True, "affinity_group_ids": [mine]}, "enforcing goes with rule")
        await refused(422, {"affinity_group_ids": [mine, mine]}, "given once")
        await refused(422, {"rule": "apart"}, "spread")
        await refused(422, {"affinity_group_ids": [far]}, "has no affinity group")
        kept = ovirt.add_group("asg-other", CLUSTER, description=owner(uuid.uuid4()))
        await refused(422, {"affinity_group_ids": [kept]}, "asg-other is the one the service keeps")
        ovirt.add_group("asg-web", CLUSTER2, description="made by hand")
        await refused(409, SPREAD, "not the group's")

        # a hard rule and fewer hosts than max_size (2): accepted with a warning
        ovirt.hosts = 1
        resp = await api_group(client, name="db", affinity={"affinity_group_ids": [mine]})
        assert resp.status_code == 201, resp.text
        assert resp.json()["affinity"] == {"rule": None, "enforcing": False, "affinity_group_ids": [mine]}
        assert "masters" in resp.json()["warnings"][0] and "1 host(s) for a max_size of 2" in resp.json()["warnings"][0]

        resp = await api_group(client, name="shop", affinity=SPREAD)
        assert resp.status_code == 201 and resp.json()["warnings"] == []
        url = f"/groups/{resp.json()['id']}"
        resp = await client.patch(url, json={"affinity": HARD})
        assert resp.json()["affinity"] == {"rule": "spread", "enforcing": True, "affinity_group_ids": []}
        assert "asg-shop" in resp.json()["warnings"][0]
        assert (await client.patch(url, json={"max_size": 1})).json()["warnings"] == []
        assert len((await client.patch(url, json={"max_size": 3})).json()["warnings"]) == 1
        assert (await client.get(url)).json()["warnings"] == []

        await controller.evaluate_and_scale(resp.json()["id"])
        [listed] = (await client.get(f"{url}/affinity-groups")).json()
        assert (listed["name"], listed["cluster_id"], listed["current"], listed["instances"]) == (
            "asg-shop", CLUSTER, True, 0)
        assert (await client.get(f"/groups/{uuid.uuid4()}/affinity-groups")).status_code == 404
        # its own affinity group has the name; a rename onto a taken one
        assert (await client.patch(url, json={"name": "shop"})).status_code == 200
        assert (await client.patch(url, json={"name": "web"})).status_code == 409

        # a new size needs no engine, another affinity does
        async def down(*args, **kwargs):
            raise sdk.ConnectionError("connection refused")

        ovirt.find_affinity_group = down
        resp = await client.patch(url, json={"max_size": 4})
        assert resp.status_code == 200 and resp.json()["max_size"] == 4
        assert (await client.patch(url, json={"affinity": SPREAD})).status_code == 502

        resp = await client.patch(url, json={"affinity": None})
        assert resp.status_code == 200 and resp.json()["affinity"] is None

    api(scenario, monkeypatch, controller_with())
