"""
Stage 9 in the controller: load balancer members (FakeProvider), the order of a termination
with them, standby, detach, the reconciliation, health checks and the replacement of unhealthy
instances by the instance maintenance policy, on a fake clock.
"""
import uuid

from ovirt_autoscaling import config, lifecycle
from ovirt_autoscaling.db import crud, lb_crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.lb import TAG, group_tag, instance_tag
from tests.conftest import (
    FakeClock,
    FakeProvider,
    make_controller,
    make_group,
    make_instance,
    requires_db,
    run_with_db,
    settle,
)

pytestmark = requires_db


async def lb_group(n=2, provisioned_ago=120, **kwargs):
    """provisioned_ago: minutes"""
    async with get_db() as db:
        group = await make_group(db, **kwargs)
        instances = [await make_instance(db, group, provisioned_ago=provisioned_ago) for _ in range(n)]
    return group, instances


async def attach(provider, group, delay=0, port=80, monitor=False):
    pool = provider.add_pool(monitor=monitor)
    async with get_db() as db:
        return await lb_crud.create_attachment(db, group.id, {
            "pool_id": pool, "loadbalancer_id": provider.pools[pool]["loadbalancers"][0]["id"],
            "protocol_port": port, "subnet_id": FakeProvider.SUBNET, "deregistration_delay": delay,
        })


def start(instances, provider=None, clock=None):
    provider = provider or FakeProvider()
    clock = clock or FakeClock()
    controller = make_controller(clock=clock, provider=provider)
    for inst in instances:
        controller.ovirt.add_vm(inst.instance_id, f"web-{str(inst.id)[-6:]}")
    # one timeline: the deletions of VMs among the calls of the provider
    destroy = controller.ovirt.destroy_vm

    async def recorded(ovirt_id, ctx, *args):
        provider.calls.append(("destroy", None, provider.addresses.get(str(ovirt_id))))
        return await destroy(ovirt_id, ctx, *args)

    controller.ovirt.destroy_vm = recorded
    return controller, provider, clock


async def evaluate(controller, group):
    await controller.evaluate_and_scale(str(group.id))
    await settle(controller)


async def instances_of(group):
    async with get_db() as db:
        return sorted(await crud.get_instances_by_group(db, group.id), key=lambda i: i.created_at)


async def instance(vm_id):
    async with get_db() as db:
        return await crud.get_instance(db, vm_id)


async def activities_of(group):
    async with get_db() as db:
        return [(a.activity, a.status) for a in reversed(await lc.list_activities(db, group.id))]


def calls_of(provider, vm_id) -> list[str]:
    address = provider.addresses.get(str(vm_id))
    return [op for op, _, addr in provider.calls if addr == address]


def test_new_instances_are_members_of_the_pools_before_they_are_in_service():
    states = []

    class Recording(FakeProvider):
        async def create_member(self, pool_id, **kwargs):
            vm_id = kwargs["tags"][2].removeprefix("instance:")
            states.append((await instance(vm_id)).lifecycle_state)
            return await super().create_member(pool_id, **kwargs)

    async def scenario():
        group, _ = await lb_group(n=0, desired=1, min_size=0)
        controller, provider, _ = start([], provider=Recording())
        attachment = await attach(provider, group, port=8080)

        await evaluate(controller, group)
        [inst] = await instances_of(group)
        assert (inst.lifecycle_state, states) == ("InService", ["Pending"])
        [member] = provider.of_pool(attachment.pool_id)
        assert member["tags"] == [TAG, group_tag(group.id), instance_tag(inst.instance_id)]
        assert (member["address"], member["protocol_port"]) == (provider.address_of(inst.instance_id), 8080)
        async with get_db() as db:
            [row] = await lb_crud.members_of_instance(db, inst.instance_id)
        assert (str(row.member_id), row.state, row.operating_status) == (member["id"], "InService", "NO_MONITOR")

    run_with_db(scenario)


def test_an_instance_that_cannot_be_registered_in_time_fails(monkeypatch):
    monkeypatch.setattr(config, "LB_REGISTER_TIMEOUT", 0)

    class NoPorts(FakeProvider):
        async def ports_of_device(self, device_id):
            return []

    async def scenario():
        group, _ = await lb_group(n=0, desired=1, min_size=0)
        controller, provider, _ = start([], provider=NoPorts())
        await attach(provider, group)

        await evaluate(controller, group)
        [inst] = await instances_of(group)
        assert (inst.status, inst.lifecycle_state) == ("failed", "Pending")
        assert provider.members == {}
        assert ("launch", "Failed") in await activities_of(group)

    run_with_db(scenario)


def test_termination_warning_then_drain_then_hooks_then_vm_then_members():
    """Steps 1-7: the VM serves during the warning; no new connections for the delay; hooks; deletion"""
    async def scenario():
        group, instances = await lb_group(desired=1, notice=120)
        async with get_db() as db:
            await lc.create_hook(db, group.id, {"name": "hook", "transition": lifecycle.TERMINATING_TRANSITION,
                                                "heartbeat_timeout": 3600})
        controller, provider, clock = start(instances)
        attachment = await attach(provider, group, delay=60)

        await evaluate(controller, group)          # registered; one instance gets the warning
        [leaving] = [i for i in await instances_of(group) if i.status == "terminating"]
        vm = str(leaving.instance_id)
        assert leaving.lifecycle_state == "InService:TerminationNotice"
        assert all(m["admin_state_up"] for m in provider.of_pool(attachment.pool_id))

        clock.advance(121)
        await evaluate(controller, group)          # Terminating: no new connections
        [member] = provider.of_pool(attachment.pool_id, vm)
        assert member["admin_state_up"] is False
        assert (await instance(vm)).lifecycle_state == "Terminating"
        async with get_db() as db:
            assert await lc.actions_of_instance(db, vm) == []

        clock.advance(59)
        await evaluate(controller, group)          # the deregistration delay is not over
        assert (await instance(vm)).lifecycle_state == "Terminating"

        clock.advance(2)
        await evaluate(controller, group)          # the hooks
        assert (await instance(vm)).lifecycle_state == "Terminating:Wait"
        assert controller.ovirt.destroyed == [] and provider.of_pool(attachment.pool_id, vm)

        async with get_db() as db:
            await lc.complete_instance_action(db, vm, None, "CONTINUE", clock())
        await controller.process_lifecycle_actions()
        await evaluate(controller, group)          # the VM, then its member
        assert calls_of(provider, vm) == ["create", "drain", "destroy", "delete"]
        assert await instance(vm) is None
        async with get_db() as db:
            assert await lb_crud.members_of_instance(db, vm) == []
        # the other instance kept serving all along
        [kept] = [i for i in instances if str(i.instance_id) != vm]
        assert calls_of(provider, kept.instance_id) == ["create"]

    run_with_db(scenario)


def test_a_cancelled_warning_never_touches_the_members():
    async def scenario():
        group, instances = await lb_group(desired=1, notice=120)
        controller, provider, clock = start(instances)
        await attach(provider, group, delay=60)
        await evaluate(controller, group)
        [leaving] = [i for i in await instances_of(group) if i.status == "terminating"]

        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 2})
        await evaluate(controller, group)
        assert (await instance(leaving.instance_id)).lifecycle_state == "InService"
        assert calls_of(provider, leaving.instance_id) == ["create"]

    run_with_db(scenario)


def test_a_forced_deletion_deletes_the_vm_then_its_members_without_draining():
    async def scenario():
        group, instances = await lb_group(desired=2)
        controller, provider, _ = start(instances)
        await attach(provider, group, delay=300)
        await evaluate(controller, group)

        vm = str(instances[0].instance_id)
        async with get_db() as db:
            await crud.request_instance_termination(db, vm, "immediate", True)
        controller.is_leader = True
        assert controller.terminate_instance(vm)
        await settle(controller)
        assert calls_of(provider, vm) == ["create", "destroy", "delete"]

    run_with_db(scenario)


def test_standby_leaves_the_pools_after_the_delay_and_exit_registers_again():
    async def scenario():
        group, instances = await lb_group(desired=2)
        controller, provider, clock = start(instances)
        attachment = await attach(provider, group, delay=30)
        await evaluate(controller, group)
        vm = str(instances[0].instance_id)

        async with get_db() as db:
            inst = await lb_crud.enter_standby(db, vm, False, clock(), "Moving VM to standby")
        assert (inst.lifecycle_state, inst.status) == ("EnteringStandby", "standby")

        await evaluate(controller, group)  # draining; the group launches a replacement right away
        assert (await instance(vm)).lifecycle_state == "EnteringStandby"
        assert provider.of_pool(attachment.pool_id, vm)[0]["admin_state_up"] is False
        assert len(controller.ovirt.created) == 1

        clock.advance(31)
        await evaluate(controller, group)
        assert (await instance(vm)).lifecycle_state == "Standby"
        assert provider.of_pool(attachment.pool_id, vm) == []
        assert len(provider.of_pool(attachment.pool_id)) == 2  # the other one and the replacement
        assert ("enter_standby", "Successful") in await activities_of(group)
        assert controller.ovirt.destroyed == []

        async with get_db() as db:
            inst = await lb_crud.exit_standby(db, vm, clock(), "Moving VM out of standby")
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 3
        assert (inst.lifecycle_state, inst.status) == ("Pending", "up")
        await evaluate(controller, group)
        assert (await instance(vm)).lifecycle_state == "InService"
        assert len(provider.of_pool(attachment.pool_id, vm)) == 1
        assert ("exit_standby", "Successful") in await activities_of(group)
        assert len(controller.ovirt.created) == 1  # no instance launched for it

    run_with_db(scenario)


def test_detach_with_members_drains_them_then_the_instance_leaves():
    async def scenario():
        group, instances = await lb_group(desired=2)
        controller, provider, clock = start(instances)
        attachment = await attach(provider, group)
        await evaluate(controller, group)
        vm = str(instances[0].instance_id)

        async with get_db() as db:
            detaching = await lc.detach_instance(db, vm, True, clock(), "Detaching VM")
        assert detaching.lifecycle_state == "Detaching"
        assert ("detach", "InProgress") in await activities_of(group)

        await evaluate(controller, group)
        assert await instance(vm) is None
        assert calls_of(provider, vm) == ["create", "drain", "delete"]
        assert provider.of_pool(attachment.pool_id, vm) == []
        assert ("detach", "Successful") in await activities_of(group)
        assert controller.ovirt.destroyed == [] and controller.ovirt.created == []

    run_with_db(scenario)


def test_the_reconciliation_only_touches_the_members_of_the_group():
    async def scenario():
        group, instances = await lb_group(desired=2)
        controller, provider, _ = start(instances)
        attachment = await attach(provider, group)
        pool = str(attachment.pool_id)
        await evaluate(controller, group)

        foreign = await provider.create_member(pool, address="10.0.9.1", protocol_port=80, subnet_id=None,
                                               name="manual", tags=["someone-else"])
        untracked = await provider.create_member(pool, address="10.0.9.2", protocol_port=80, subnet_id=None,
                                                 name="lost", tags=[TAG, group_tag(group.id),
                                                                    instance_tag(uuid.uuid4())])
        vm = str(instances[0].instance_id)
        [gone] = provider.of_pool(pool, vm)
        del provider.members[gone["id"]]                     # deleted by someone
        [other] = provider.of_pool(pool, instances[1].instance_id)
        provider.members[other["id"]]["operating_status"] = "ONLINE"

        await evaluate(controller, group)
        assert foreign["id"] in provider.members and untracked["id"] not in provider.members
        [again] = provider.of_pool(pool, vm)
        async with get_db() as db:
            rows = {str(m.instance_id): m for m in await lb_crud.members_of_group(db, group.id)}
        assert str(rows[vm].member_id) == again["id"]
        assert rows[str(instances[1].instance_id)].operating_status == "ONLINE"

    run_with_db(scenario)


def test_removing_a_pool_drains_and_deletes_its_members_then_the_attachment():
    async def scenario():
        group, instances = await lb_group(desired=2)
        controller, provider, clock = start(instances)
        attachment = await attach(provider, group, delay=30)
        await evaluate(controller, group)

        async with get_db() as db:
            await lb_crud.remove_attachment(db, attachment.id)
        await evaluate(controller, group)
        assert all(not m["admin_state_up"] for m in provider.of_pool(attachment.pool_id))
        clock.advance(31)
        await evaluate(controller, group)
        assert provider.of_pool(attachment.pool_id) == []
        async with get_db() as db:
            assert await lb_crud.list_attachments(db, group.id) == []
            assert await lb_crud.members_of_group(db, group.id) == []

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# Health checks and replacement
# ---------------------------------------------------------------------------

def test_a_vm_down_on_two_checks_is_replaced_terminate_first_without_a_policy():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0)
        controller, provider, clock = start(instances)
        vm = str(instances[0].instance_id)
        controller.ovirt.vms[vm].status = "paused"

        await evaluate(controller, group)                     # first check: not yet
        assert (await instance(vm)).health_status == "Healthy"
        clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
        await evaluate(controller, group)
        old = await instance(vm)
        assert (old.health_status, old.status) == ("Unhealthy", "terminating")
        assert "paused" in old.health_status_reason
        assert len(controller.ovirt.created) == 1             # the gap is filled
        await evaluate(controller, group)
        assert vm in controller.ovirt.destroyed

    run_with_db(scenario)


def test_unknown_vms_get_time_to_come_back(monkeypatch):
    """The engine lost the host: its VMs may be running, all of them are 'unknown' at once"""
    monkeypatch.setattr(config, "UNKNOWN_VM_TIMEOUT", 120)

    async def scenario():
        group, instances = await lb_group(desired=2, grace=0)
        controller, provider, clock = start(instances)
        vms = [str(i.instance_id) for i in instances]
        get_vm = controller.ovirt.get_vm

        async def check(*statuses, times=1):
            """The health of the instances after so many checks, 40 s apart, with these VM statuses"""
            for vm, status in zip(vms, statuses):
                controller.ovirt.vms[vm].status = status
            for _ in range(times):
                clock.advance(40)
                await evaluate(controller, group)
            found = [await instance(vm) for vm in vms]
            return [i.health_status if i else None for i in found]

        async def no_answer(ovirt_id):
            raise RuntimeError("503")

        healthy = ["Healthy", "Healthy"]
        assert await check("unknown", "unknown", times=3) == healthy      # 80 s
        assert await check("up", "up") == healthy                         # back: from the start again
        assert await check("unknown", "unknown", times=3) == healthy

        controller.ovirt.get_vm = no_answer                               # the engine restarts
        assert await check() == healthy
        controller.ovirt.get_vm = get_vm
        assert await check("unknown", "unknown", times=3) == healthy

        controller._vm_unknown.pop(vms[1])                                # seen later than the other one
        assert await check("unknown", "unknown") == ["Unhealthy", "Healthy"]
        assert "unknown for 120s" in (await instance(vms[0])).health_status_reason
        # the host was fenced: the VM is down for certain, two checks are enough
        assert (await check("unknown", "down", times=2))[1] != "Healthy"

    run_with_db(scenario)


def test_unknown_vms_without_a_timeout_are_like_vms_down(monkeypatch):
    monkeypatch.setattr(config, "UNKNOWN_VM_TIMEOUT", 0)

    async def scenario():
        group, instances = await lb_group(desired=2, grace=0)
        controller, provider, clock = start(instances)
        vm = str(instances[0].instance_id)
        controller.ovirt.vms[vm].status = "unknown"
        await evaluate(controller, group)
        assert (await instance(vm)).health_status == "Healthy"
        clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
        await evaluate(controller, group)
        assert (await instance(vm)).health_status == "Unhealthy"

    run_with_db(scenario)


def test_a_new_leader_does_not_count_what_it_saw_before():
    async def scenario():
        controller = make_controller()
        controller._vm_unknown["vm"], controller._vm_bad["vm"] = controller.clock(), 1
        assert await controller._ensure_leader()
        assert not controller._vm_unknown and not controller._vm_bad
        controller._vm_bad["vm"] = 1
        assert await controller._ensure_leader()              # a renewal keeps them
        assert controller._vm_bad == {"vm": 1}

    run_with_db(scenario)


def test_the_lb_health_check_replaces_a_member_in_error():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, health_check="lb")
        controller, provider, clock = start(instances)
        attachment = await attach(provider, group, monitor=True)
        await evaluate(controller, group)
        vm = str(instances[0].instance_id)
        [member] = provider.of_pool(attachment.pool_id, vm)
        provider.members[member["id"]]["operating_status"] = "ERROR"

        clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
        await evaluate(controller, group)
        old = await instance(vm)
        assert old.health_status == "Unhealthy" and "health monitor" in old.health_status_reason

    run_with_db(scenario)


def test_the_grace_period_spares_new_instances():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=3600, provisioned_ago=1)
        controller, provider, clock = start(instances)
        controller.ovirt.vms[str(instances[0].instance_id)].status = "not_responding"
        for _ in range(3):
            await evaluate(controller, group)
            clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
        assert (await instance(instances[0].instance_id)).health_status == "Healthy"

    run_with_db(scenario)


def test_launch_before_terminate_keeps_the_capacity():
    observed = []

    async def scenario():
        group, instances = await lb_group(desired=2, maintenance=(100, 200))
        old = str(instances[0].instance_id)

        class Watching(FakeProvider):
            async def create_member(self, pool_id, **kwargs):
                if instance_tag(old) not in kwargs["tags"]:
                    observed.append((await instance(old)).lifecycle_state)
                return await super().create_member(pool_id, **kwargs)

        controller, provider, clock = start(instances, provider=Watching())
        attachment = await attach(provider, group)
        await evaluate(controller, group)
        observed.clear()

        async with get_db() as db:
            await lb_crud.set_health(db, old, "Unhealthy", False, clock())
        await evaluate(controller, group)
        assert observed == ["InService"]                      # the replacement registered first
        new = [i for i in await instances_of(group) if str(i.instance_id) not in
               {str(x.instance_id) for x in instances}]
        assert [(i.lifecycle_state, i.replacement_of) for i in new] == [("InService", None)]
        gone = await instance(old)
        assert (gone.status, gone.lifecycle_state) == ("terminating", "Terminating")
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 2

        await evaluate(controller, group)
        assert old in controller.ovirt.destroyed and provider.of_pool(attachment.pool_id, old) == []
        assert len(controller.ovirt.created) == 1
        assert ("terminate", "Successful") in await activities_of(group)

    run_with_db(scenario)


def test_healthy_takes_back_unhealthy_until_the_replacement_started():
    async def scenario():
        group, instances = await lb_group(desired=2, maintenance=(100, 200))
        controller, provider, clock = start(instances)
        vm = str(instances[0].instance_id)
        async with get_db() as db:
            await lb_crud.set_health(db, vm, "Unhealthy", False, clock())
            await lb_crud.set_health(db, vm, "Healthy", False, clock())
        await evaluate(controller, group)
        assert controller.ovirt.created == []

        async with get_db() as db:
            await lb_crud.set_health(db, vm, "Unhealthy", False, clock())
            replacement = await make_instance(db, group, status="image_locked", provisioned=False)
            replacement.replacement_of = instances[0].instance_id
            await db.commit()
        async with get_db() as db:
            try:
                await lb_crud.set_health(db, vm, "Healthy", False, clock())
                raise AssertionError("Healthy after the replacement started")
            except crud.Conflict as e:
                assert "started" in str(e)

    run_with_db(scenario)


def test_without_room_in_the_profile_the_instance_is_terminated_first():
    async def scenario():
        # 2 vCPUs a VM, 4 in the profile: no room for a third one
        group, instances = await lb_group(desired=2, maintenance=(100, 200), cpu_max=4)
        controller, provider, clock = start(instances)
        vm = str(instances[0].instance_id)
        async with get_db() as db:
            await lb_crud.set_health(db, vm, "Unhealthy", False, clock())

        await evaluate(controller, group)
        assert (await instance(vm)).status == "terminating"
        assert controller.ovirt.created == []
        assert any("no room" in event for event in controller.ovirt.events)

        await evaluate(controller, group)    # the old VM is deleted
        await evaluate(controller, group)    # then the room is used
        assert vm in controller.ovirt.destroyed and len(controller.ovirt.created) == 1

    run_with_db(scenario)


def test_terminate_first_with_a_policy_keeps_the_minimum():
    async def scenario():
        group, instances = await lb_group(n=4, desired=4, maintenance=(50, 100))
        controller, provider, clock = start(instances)
        async with get_db() as db:
            for inst in instances:
                await lb_crud.set_health(db, inst.instance_id, "Unhealthy", False, clock())
        await evaluate(controller, group)
        leaving = [i for i in await instances_of(group) if i.status == "terminating"]
        assert len(leaving) == 2                              # 50 % of 4 stay in service

    run_with_db(scenario)


def test_a_replacement_goes_on_after_a_restart_of_the_controller():
    async def scenario():
        group, instances = await lb_group(desired=2, maintenance=(100, 200))
        old = instances[0]
        async with get_db() as db:
            await lb_crud.set_health(db, old.instance_id, "Unhealthy", False, FakeClock()())
            # the row of the replacement was written, then the controller stopped
            replacement = await make_instance(db, group, status="image_locked", provisioned=False)
            replacement.replacement_of = old.instance_id
            await db.commit()
            replacement_vm = str(replacement.instance_id)
        controller, provider, clock = start(instances + [replacement])

        await evaluate(controller, group)                      # no second replacement
        assert controller.ovirt.created == []
        assert (await instance(old.instance_id)).lifecycle_state == "InService"

        await controller.recover_inflight_instances()
        await settle(controller)
        assert (await instance(replacement_vm)).lifecycle_state == "InService"
        assert (await instance(old.instance_id)).status == "terminating"

    run_with_db(scenario)
