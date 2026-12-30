"""Controller scenarios against a real database; oVirt and Prometheus are faked."""
import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import update

from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import ControllerLease
from ovirt_autoscaling.db.types import db_ago
from tests.conftest import (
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

pytestmark = requires_db


async def load(group_id):
    async with get_db() as db:
        group = await crud.get_autoscaling_group(db, group_id)
        instances = await crud.get_instances_by_group(db, group_id)
    return group, instances


def statuses(instances):
    return sorted(i.status for i in instances)


def name_vms(ovirt, group, instances):
    for inst in instances:
        ovirt.add_vm(inst.instance_id, f"{group.naming_template}-{str(inst.id)[-6:]}")


def test_scale_up_wins_when_rules_disagree():
    """CPU idle + RAM overloaded: the group grows, nothing is drained (rule order does not matter)"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2)
            await make_rule(db, group, "cpu", ">", 70, adj=1)
            await make_rule(db, group, "ram", ">", 80, adj=2)
            for _ in range(2):
                await make_instance(db, group)

        controller = make_controller(metrics=FakeMetrics({"cpu": 5.0, "ram": 95.0}))
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, instances = await load(group.id)
        assert group.desired_capacity == 4
        assert len(controller.ovirt.created) == 2
        assert "terminating" not in statuses(instances)
        assert all(i.provisioned for i in instances)

    run_with_db(scenario)


def test_prometheus_outage_does_not_scale_down():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            await make_rule(db, group, "cpu", ">", 70)
            for _ in range(3):
                await make_instance(db, group)

        controller = make_controller(metrics=FakeMetrics({"cpu": None}))
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, instances = await load(group.id)
        assert group.desired_capacity == 3
        assert statuses(instances) == ["up", "up", "up"]

    run_with_db(scenario)


def test_soft_scale_down_drains_the_least_loaded_instance():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            await make_rule(db, group, "cpu", ">", 70)
            instances = [await make_instance(db, group) for _ in range(3)]

        loads = {f"{group.naming_template}-{str(i.id)[-6:]}": 40.0 for i in instances[:2]}
        controller = make_controller(metrics=FakeMetrics({"cpu": 2.0}, loads=loads))
        name_vms(controller.ovirt, group, instances)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, current = await load(group.id)
        assert group.desired_capacity == 2
        drained = [i for i in current if i.status == "terminating"]
        assert [i.id for i in drained] == [instances[2].id]
        async with get_db() as db:
            timer = await crud.get_autoscaling_timer(db, group.id)
        assert timer.not_before_down > datetime.now(timezone.utc)

        # the next cycle deletes it; cooldown blocks a second scale-down
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert len(current) == 2 and statuses(current) == ["up", "up"]
        assert controller.ovirt.destroyed == [str(instances[2].instance_id)]

    run_with_db(scenario)


def test_profile_ram_limit_bounds_scale_up_to_whole_instances():
    """RAM is the binding profile limit: 24 GiB / 4 GiB = 6 instances (used to crash with range(float))"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=4, cpu_max=100, ram_max=24)
            await make_rule(db, group, "cpu", ">", 70, adj=3)
            for _ in range(4):
                await make_instance(db, group)

        controller = make_controller(ovirt=FakeOVirt(cpu=2, ram_gb=4.0), metrics=FakeMetrics({"cpu": 90.0}))
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, instances = await load(group.id)
        assert group.desired_capacity == 6
        assert len(instances) == 6

        # at the limit: no new VMs, a single (throttled) warning
        controller.metrics = FakeMetrics({"cpu": 95.0})
        for _ in range(3):
            await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert len(controller.ovirt.created) == 2
        assert sum("limit reached" in e for e in controller.ovirt.events) == 1

    run_with_db(scenario)


def test_reconcile_drains_the_excess_instance_and_deletes_it_next_cycle():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=4)
            instances = [await make_instance(db, group) for _ in range(4)]
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 3})

        controller = make_controller()
        name_vms(controller.ovirt, group, instances)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        drained = [i for i in current if i.status == "terminating"]
        assert len(drained) == 1 and controller.ovirt.destroyed == []
        (event,) = [e for e in controller.ovirt.events if "Started graceful drain" in e]
        assert controller.ovirt.event_vms[event] == str(drained[0].instance_id)

        # the drained instance is not counted: no second drain, it is deleted
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        assert statuses(current) == ["up", "up", "up"]
        assert controller.ovirt.destroyed == [str(drained[0].instance_id)]

    run_with_db(scenario)


def test_drained_instance_returns_to_service_when_capacity_is_needed():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            instances = [await make_instance(db, group) for _ in range(2)]
            # in its termination notice: it can return to service
            draining = await make_instance(db, group, status="terminating", lifecycle_state="InService:TerminationNotice",
                                           termination_time=datetime.now(timezone.utc) + timedelta(seconds=60))
            # its termination has started: it cannot
            started = await make_instance(db, group, status="terminating", lifecycle_state="Terminating:Wait")

        controller = make_controller()
        name_vms(controller.ovirt, group, instances + [draining, started])

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        _, current = await load(group.id)
        assert statuses(current) == ["terminating", "up", "up", "up"]
        assert [i.lifecycle_state for i in current if i.status == "up"] == ["InService"] * 3
        assert controller.ovirt.created == [] and controller.ovirt.destroyed == []
        (event,) = [e for e in controller.ovirt.events if "Drain cancelled" in e]
        assert controller.ovirt.event_vms[event] == str(draining.instance_id)

    run_with_db(scenario)


SIGNALS = {
    # name: (rule operator, threshold, metric value, desired_capacity after one cycle in the 'metrics' mode)
    "load above a '>' rule": (">", 70, 95.0, 4),
    "load far below a '>' rule (soft scale-down)": (">", 70, 2.0, 2),
    "load below a '<' rule": ("<", 20, 10.0, 2),
    "load between the thresholds": (">", 70, 50.0, 3),
    "no data": (">", 70, None, 3),
}


@pytest.mark.parametrize("mode", ["metrics", "manual"])
@pytest.mark.parametrize("signal", list(SIGNALS))
def test_scaling_mode_decides_whether_rules_change_the_desired_capacity(mode, signal):
    operator, threshold, value, desired_with_rules = SIGNALS[signal]

    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3, scaling_mode=mode)
            await make_rule(db, group, "cpu", operator, threshold)
            instances = [await make_instance(db, group) for _ in range(3)]

        controller = make_controller(metrics=FakeMetrics({"cpu": value}))
        name_vms(controller.ovirt, group, instances)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, current = await load(group.id)
        expected = desired_with_rules if mode == "metrics" else 3
        assert group.desired_capacity == expected
        assert len([i for i in current if i.status != "terminating"]) == expected
        if mode == "manual":
            assert controller.ovirt.created == [] and statuses(current) == ["up", "up", "up"]

    run_with_db(scenario)


@pytest.mark.parametrize("mode, desired, created", [("metrics", 2, 0), ("manual", 3, 1)])
def test_failed_instance_lowers_desired_capacity_only_in_the_metrics_mode(mode, desired, created):
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, min_size=1, desired=3, scaling_mode=mode)
            for _ in range(2):
                await make_instance(db, group)
            await make_instance(db, group, status="failed", provisioned=False)

        controller = make_controller(metrics=FakeMetrics())
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, _ = await load(group.id)
        assert group.desired_capacity == desired
        assert len(controller.ovirt.created) == created

    run_with_db(scenario)


def test_manual_group_follows_set_desired_capacity():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, min_size=0, desired=1, scaling_mode="manual")
            await make_rule(db, group, "cpu", ">", 70)

        controller = make_controller(metrics=FakeMetrics({"cpu": 99.0}))
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, instances = await load(group.id)
        assert group.desired_capacity == 1 and len(instances) == 1

        async with get_db() as db:
            await crud.set_desired_capacity(db, group.id, 3)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, instances = await load(group.id)
        assert group.desired_capacity == 3 and statuses(instances) == ["up", "up", "up"]

        async with get_db() as db:
            await crud.set_desired_capacity(db, group.id, 0)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, instances = await load(group.id)
        assert statuses(instances) == ["terminating"] * 3

    run_with_db(scenario)


def test_failed_start_marks_instance_failed():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)

        ovirt = FakeOVirt()
        ovirt.start_ok = False
        controller = make_controller(ovirt=ovirt)
        controller.start_retries, controller.start_delay = 2, 0

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        _, instances = await load(group.id)
        assert statuses(instances) == ["failed"]
        assert not instances[0].provisioned
        assert controller._creating[str(group.id)] == 0

    run_with_db(scenario)


def test_new_vm_gets_final_name_and_is_in_service_once_it_has_an_ip():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, naming="web")

        controller = make_controller()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        _, instances = await load(group.id)
        assert len(instances) == 1
        assert controller.ovirt.created == [f"web-{str(instances[0].id)[-6:]}"]
        assert instances[0].status == "up"
        assert instances[0].provisioned and instances[0].provisioned_at is not None
        assert any(controller.ovirt.created[0] in e and "10.0.0.10" in e for e in controller.ovirt.events)

    run_with_db(scenario)


def test_restart_resumes_unprovisioned_instances():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            inst = await make_instance(db, group, provisioned=False, created_ago=10)
            failed = await make_instance(db, group, status="failed", provisioned=False)

        controller = make_controller()
        controller.ovirt.add_vm(inst.instance_id, "web-abcdef")
        await controller.recover_inflight_instances()
        await settle(controller)

        async with get_db() as db:
            assert (await crud.get_instance(db, inst.instance_id)).provisioned
            assert not (await crud.get_instance(db, failed.instance_id)).provisioned
        # a resumed instance is not announced again
        assert controller.ovirt.events == []

    run_with_db(scenario)


def test_instance_deleted_during_bring_up_is_not_put_in_service():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            inst = await make_instance(db, group, provisioned=False, created_ago=10)

        controller = make_controller()
        controller.ovirt.add_vm(inst.instance_id, "web-abcdef")
        wait_for_ip = controller.ovirt.wait_for_vm_ip

        async def deleted_meanwhile(ovirt_id, ctx, timeout=0, interval=0):
            assert controller._claim(str(ovirt_id))
            return await wait_for_ip(ovirt_id, ctx, timeout, interval)

        controller.ovirt.wait_for_vm_ip = deleted_meanwhile
        await controller.recover_inflight_instances()
        await settle(controller)

        async with get_db() as db:
            assert not (await crud.get_instance(db, inst.instance_id)).provisioned

    run_with_db(scenario)


def test_watchdog_removes_only_stuck_instances():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, min_size=0)
            old_failed = await make_instance(db, group, status="failed", provisioned=False, created_ago=30)
            await make_instance(db, group, status="failed", provisioned=False, created_ago=2)
            stuck = await make_instance(db, group, provisioned=False, created_ago=200)
            await make_instance(db, group, provisioned=False, created_ago=30)

        controller = make_controller()
        await controller.cleanup_failed_instances()
        await settle(controller)

        assert sorted(controller.ovirt.destroyed) == sorted([str(old_failed.instance_id), str(stuck.instance_id)])
        _, instances = await load(group.id)
        assert len(instances) == 2

    run_with_db(scenario)


def test_group_deletion():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2)
            await make_rule(db, group)
            instances = [await make_instance(db, group) for _ in range(2)]
            await crud.mark_autoscaling_group_for_deletion(db, group.id)

        controller = make_controller()
        name_vms(controller.ovirt, group, instances)
        await controller.delete_group(str(group.id))

        assert sorted(controller.ovirt.destroyed) == sorted(str(i.instance_id) for i in instances)
        group, current = await load(group.id)
        assert group is None and current == []

    run_with_db(scenario)


def test_terminate_instance_via_api_path():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            inst = await make_instance(db, group, status="terminating")

        controller = make_controller()
        name_vms(controller.ovirt, group, [inst])
        assert not controller.terminate_instance(str(inst.instance_id))  # standby: leader deletes it
        controller.is_leader = True
        assert controller.terminate_instance(str(inst.instance_id))
        assert not controller.terminate_instance(str(inst.instance_id))  # already in progress
        await settle(controller)

        assert controller.ovirt.destroyed == [str(inst.instance_id)]
        _, current = await load(group.id)
        assert current == []

    run_with_db(scenario)


def test_rate_limit_counts_recent_instances_on_db_clock():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db)
            await make_instance(db, group, created_ago=5)
            await make_instance(db, group, created_ago=30)
            assert await crud.count_instances_created_since(db, group.id, 12) == 1

    run_with_db(scenario)


def test_timer_upsert_and_conditional_status():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db)
            first = datetime.now(timezone.utc) + timedelta(minutes=5)
            second = first + timedelta(minutes=5)
            await crud.create_or_update_autoscaling_timer(db, group.id, {"not_before_down": first})
            timer = await crud.create_or_update_autoscaling_timer(db, group.id, {"not_before_down": second})
            assert timer.not_before_down == second

            inst = await make_instance(db, group, status="terminating", lifecycle_state="InService:TerminationNotice")
            assert not await crud.set_instance_status(db, inst.instance_id, "up")
            assert await crud.cancel_instance_drain(db, inst.instance_id)
            assert (await crud.get_instance(db, inst.instance_id)).status == "up"

    run_with_db(scenario)


def test_termination_request_is_stored_atomically_and_never_cancelled():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3, min_size=2)
            first, second, _ = [await make_instance(db, group) for _ in range(3)]

            inst = await crud.request_instance_termination(db, first.instance_id, "drain", True)
            assert (inst.status, inst.termination_requested) == ("terminating", "drain")
            assert not await crud.cancel_instance_drain(db, first.instance_id)
            assert not await crud.mark_instance_draining(db, first.instance_id)

            # at min_size nothing changes
            with pytest.raises(crud.Conflict):
                await crud.request_instance_termination(db, second.instance_id, "drain", True)

            # a repeated request does not lower desired_capacity again; immediate wins over drain
            await crud.request_instance_termination(db, first.instance_id, "immediate", True)
            inst = await crud.request_instance_termination(db, first.instance_id, "drain", True)
            assert inst.termination_requested == "immediate"
            assert [i.instance_id for i in await crud.get_immediate_terminations(db)] == [first.instance_id]
            assert await crud.request_instance_termination(db, uuid.uuid4(), "drain", False) is None

        group, instances = await load(group.id)
        assert group.desired_capacity == 2
        assert next(i for i in instances if i.id == second.id).status == "up"

    run_with_db(scenario)


def test_chosen_instance_is_not_returned_to_service_when_capacity_is_needed():
    """Removal via API (drain): not returned to service, the group gets a new VM instead"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            instances = [await make_instance(db, group) for _ in range(3)]
            await crud.request_instance_termination(db, instances[0].instance_id, "drain", True)
            # e.g. the queue-based scaler asks for 3 again
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 3})

        controller = make_controller()
        name_vms(controller.ovirt, group, instances)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        assert controller.ovirt.destroyed == [str(instances[0].instance_id)]
        assert len(controller.ovirt.created) == 1
        assert statuses(current) == ["up", "up", "up"]

    run_with_db(scenario)


def test_immediate_removal_stored_by_standby_is_done_by_leader():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2)
            instances = [await make_instance(db, group) for _ in range(2)]
            await crud.request_instance_termination(db, instances[0].instance_id, "immediate", False)

        controller = make_controller()
        name_vms(controller.ovirt, group, instances)

        await controller._schedule_requested_terminations()
        assert controller._tasks == set()  # standby
        controller.is_leader = True
        await controller._schedule_requested_terminations()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        assert controller.ovirt.destroyed == [str(instances[0].instance_id)]
        assert len(controller.ovirt.created) == 1  # replacement: desired_capacity was not lowered

    run_with_db(scenario)


async def expire_lease():
    """As if the lease ran out: its holder did not renew it in time"""
    async with get_db() as db:
        await db.execute(update(ControllerLease).values(expires_at=db_ago(1)))
        await db.commit()


def test_only_one_controller_holds_the_lease_and_a_standby_takes_over_when_it_expires():
    async def scenario():
        first, second = make_controller(), make_controller()
        assert await first._ensure_leader()
        assert not await second._ensure_leader()
        assert await first._ensure_leader()  # renewal
        assert not await second._ensure_leader()

        await expire_lease()
        assert await second._ensure_leader()
        async with get_db() as db:
            assert (await crud.get_lease(db, "controller")).holder == second.holder

        # the old leader learns it at its next renewal and cancels its work in progress
        work = first._spawn(asyncio.sleep(3600), "work")
        assert not await first._ensure_leader()
        await asyncio.sleep(0)
        assert work.cancelled() and not first.is_leader

    run_with_db(scenario)


def test_a_released_lease_is_taken_over_right_away():
    async def scenario():
        first, second = make_controller(), make_controller()
        assert await first._ensure_leader()
        await first._release_leadership()
        assert not first.is_leader
        assert await second._ensure_leader()

    run_with_db(scenario)


def test_leader_keeps_acting_while_its_lease_lasts_when_the_database_fails(monkeypatch):
    async def scenario():
        leader = make_controller()
        assert await leader._ensure_leader()
        work = leader._spawn(asyncio.sleep(3600), "work")

        async def failing(*args, **kwargs):
            raise ConnectionError("database down")

        monkeypatch.setattr("ovirt_autoscaling.controller.scaling.acquire_lease", failing)
        assert await leader._ensure_leader()
        assert not work.done()

        leader._lease_until = 0.0  # the lease has run out meanwhile
        with pytest.raises(ConnectionError):
            await leader._ensure_leader()
        await asyncio.sleep(0)
        assert work.cancelled() and not leader.is_leader

    run_with_db(scenario)
