"""Controller scenarios against a real Postgres; oVirt, Prometheus and Jenkins are faked."""
import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

import config
from db import crud
from db.database import get_db
from tests.conftest import (
    FakeJobChecker,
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
        assert len(controller.jenkins_monitor.started) == 2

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


def test_soft_scale_down_drains_one_idle_instance():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            await make_rule(db, group, "cpu", ">", 70)
            instances = [await make_instance(db, group) for _ in range(3)]

        jobs = FakeJobChecker()
        controller = make_controller(metrics=FakeMetrics({"cpu": 2.0}), jobs=jobs)
        name_vms(controller.ovirt, group, instances)
        jobs.jobs = {f"{group.naming_template}-{str(i.id)[-6:]}": 1 for i in instances[:2]}  # two are busy

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, current = await load(group.id)
        assert group.desired_capacity == 2
        drained = [i for i in current if i.status == "terminating"]
        assert [i.id for i in drained] == [instances[2].id]
        assert jobs.disabled == [f"{group.naming_template}-{str(instances[2].id)[-6:]}"]
        async with get_db() as db:
            timer = await crud.get_autoscaling_timer(db, group.id)
        assert timer.not_before_down > datetime.now(timezone.utc)

        # the next cycle deletes it once idle; cooldown blocks a second scale-down
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        group, current = await load(group.id)
        assert len(current) == 2 and statuses(current) == ["up", "up"]
        assert controller.ovirt.destroyed == [str(instances[2].instance_id)]

    run_with_db(scenario)


def test_scale_down_not_started_when_agents_cannot_be_disabled():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2)
            await make_rule(db, group, "cpu", ">", 70)
            for _ in range(2):
                await make_instance(db, group)

        jobs = FakeJobChecker()
        jobs.disable_ok = False
        controller = make_controller(metrics=FakeMetrics({"cpu": 1.0}), jobs=jobs)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        group, instances = await load(group.id)
        assert group.desired_capacity == 2
        assert statuses(instances) == ["up", "up"]
        # agents taken offline before the failure are brought back
        assert jobs.enabled == jobs.disabled and len(jobs.enabled) == 2
        async with get_db() as db:
            assert await crud.get_autoscaling_timer(db, group.id) is None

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


def test_reconcile_drain_does_not_cascade_while_instance_is_busy():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=4)
            instances = [await make_instance(db, group) for _ in range(4)]
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 3})

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, instances)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        drained = [i for i in current if i.status == "terminating"]
        assert len(drained) == 1

        # the drained instance keeps running a job for several cycles
        jobs.jobs[f"{group.naming_template}-{str(drained[0].id)[-6:]}"] = 1
        for _ in range(3):
            await controller.evaluate_and_scale(str(group.id))
            await settle(controller)
        _, current = await load(group.id)
        assert statuses(current).count("terminating") == 1
        assert controller.ovirt.destroyed == []

        jobs.jobs.clear()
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
            draining = await make_instance(db, group, status="terminating")

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, instances + [draining])
        hostname = f"{group.naming_template}-{str(draining.id)[-6:]}"
        jobs.jobs[hostname] = 1  # still busy, so it was not deleted yet

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        _, current = await load(group.id)
        assert statuses(current) == ["up", "up", "up"]
        assert jobs.enabled == [hostname]
        assert controller.ovirt.created == []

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
        assert controller.jenkins_monitor.started == []
        assert controller._creating[str(group.id)] == 0

    run_with_db(scenario)


def test_new_vm_gets_final_name_and_is_provisioned():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, naming="lon2-tvbs-runner")

        controller = make_controller()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        _, instances = await load(group.id)
        assert len(instances) == 1
        assert controller.ovirt.created == [f"lon2-tvbs-runner-{str(instances[0].id)[-6:]}"]
        assert instances[0].status == "up"
        started = controller.jenkins_monitor.started[0]
        assert started["vm_name"] == controller.ovirt.created[0] and started["resume"] is False

    run_with_db(scenario)


def test_restart_resumes_unprovisioned_instances():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            inst = await make_instance(db, group, provisioned=False, created_ago=10)
            await make_instance(db, group, status="failed", provisioned=False)

        controller = make_controller()
        controller.ovirt.add_vm(inst.instance_id, "dal2-gitlab-runner-abcdef")
        await controller.recover_inflight_instances()
        await settle(controller)

        assert controller.jenkins_monitor.started == [{
            "vm_id": str(inst.instance_id), "vm_name": "dal2-gitlab-runner-abcdef",
            "vm_ip": "10.0.0.10", "role": "tvbs-runner", "resume": True,
        }]

    run_with_db(scenario)


def test_no_jenkins_job_for_an_instance_deleted_during_bring_up():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            inst = await make_instance(db, group, provisioned=False, created_ago=10)

        controller = make_controller()
        controller.ovirt.add_vm(inst.instance_id, "dal2-gitlab-runner-abcdef")
        wait_for_ip = controller.ovirt.wait_for_vm_ip

        async def deleted_meanwhile(ovirt_id, ctx, timeout=0, interval=0):
            assert controller._claim(str(ovirt_id))
            return await wait_for_ip(ovirt_id, ctx, timeout, interval)

        controller.ovirt.wait_for_vm_ip = deleted_meanwhile
        await controller.recover_inflight_instances()
        await settle(controller)

        assert controller.jenkins_monitor.started == []

    run_with_db(scenario)


def test_watchdog_removes_only_stuck_instances():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, min_size=0)
            old_failed = await make_instance(db, group, status="failed", provisioned=False, created_ago=30)
            await make_instance(db, group, status="failed", provisioned=False, created_ago=2)
            stuck = await make_instance(db, group, provisioned=False, created_ago=200)
            monitored = await make_instance(db, group, provisioned=False, created_ago=200)
            await make_instance(db, group, provisioned=False, created_ago=30)

        controller = make_controller()
        controller.jenkins_monitor.active_jobs[str(monitored.instance_id)] = object()
        await controller.cleanup_failed_instances()
        await settle(controller)

        assert sorted(controller.ovirt.destroyed) == sorted([str(old_failed.instance_id), str(stuck.instance_id)])
        _, instances = await load(group.id)
        assert len(instances) == 3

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

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, [inst])
        assert not controller.terminate_instance(str(inst.instance_id))  # standby: leader deletes it
        controller.is_leader = True
        assert controller.terminate_instance(str(inst.instance_id))
        assert not controller.terminate_instance(str(inst.instance_id))  # already in progress
        await settle(controller)

        assert controller.ovirt.destroyed == [str(inst.instance_id)]
        assert jobs.disabled == [f"{group.naming_template}-{str(inst.id)[-6:]}"]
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

            inst = await make_instance(db, group, status="terminating")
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


def test_chosen_instance_keeps_draining_when_capacity_is_needed():
    """Removal via API (drain): not returned to service, the group gets a new VM; deleted once idle"""
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=3)
            instances = [await make_instance(db, group) for _ in range(3)]
            await crud.request_instance_termination(db, instances[0].instance_id, "drain", True)
            # e.g. the queue-based scaler asks for 3 again
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 3})

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, instances)
        chosen = f"{group.naming_template}-{str(instances[0].id)[-6:]}"
        jobs.jobs[chosen] = 1  # still running a build

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        assert next(i for i in current if i.id == instances[0].id).status == "terminating"
        assert jobs.enabled == [] and jobs.disabled == [chosen]
        assert len(controller.ovirt.created) == 1 and controller.ovirt.destroyed == []

        jobs.jobs[chosen] = 0
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        _, current = await load(group.id)
        assert controller.ovirt.destroyed == [str(instances[0].instance_id)]
        assert statuses(current) == ["up", "up", "up"]

    run_with_db(scenario)


def test_immediate_removal_stored_by_standby_is_done_by_leader():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2)
            instances = [await make_instance(db, group) for _ in range(2)]
            await crud.request_instance_termination(db, instances[0].instance_id, "immediate", False)

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, instances)
        chosen = f"{group.naming_template}-{str(instances[0].id)[-6:]}"
        jobs.jobs[chosen] = 2  # running jobs are not awaited

        await controller._schedule_requested_terminations()
        assert controller._tasks == set()  # standby
        controller.is_leader = True
        await controller._schedule_requested_terminations()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        assert controller.ovirt.destroyed == [str(instances[0].instance_id)]
        assert jobs.disabled == [chosen]
        assert len(controller.ovirt.created) == 1  # replacement: desired_capacity was not lowered

    run_with_db(scenario)


def test_reaper_when_job_check_fails(monkeypatch):
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=0, min_size=0)
            unreachable = await make_instance(db, group, status="terminating")
            stopped = await make_instance(db, group, status="terminating")
            unprovisioned = await make_instance(db, group, status="terminating", provisioned=False)

        jobs = FakeJobChecker()
        controller = make_controller(jobs=jobs)
        name_vms(controller.ovirt, group, [unreachable, stopped, unprovisioned])
        controller.ovirt.vms[str(stopped.instance_id)].status = "down"
        for inst in (unreachable, stopped):
            jobs.jobs[f"{group.naming_template}-{str(inst.id)[-6:]}"] = None

        # a stopped VM and a VM that was never provisioned have no jobs
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert sorted(controller.ovirt.destroyed) == sorted([str(stopped.instance_id), str(unprovisioned.instance_id)])

        # a running VM whose jobs cannot be checked is deleted after DRAIN_UNREACHABLE_TIMEOUT_MINUTES
        monkeypatch.setattr(config, "DRAIN_UNREACHABLE_TIMEOUT_MINUTES", 0)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert str(unreachable.instance_id) in controller.ovirt.destroyed
        _, current = await load(group.id)
        assert current == []

    run_with_db(scenario)


def test_lost_leadership_cancels_work_in_progress():
    async def scenario():
        old_leader, new_leader = make_controller(), make_controller()
        assert await new_leader._ensure_leader()

        # the old leader lost the connection holding its lock and the new one took over
        old_leader.is_leader, old_leader._lost_leadership = True, True
        work = old_leader._spawn(asyncio.sleep(3600), "work")
        assert not await old_leader._ensure_leader()
        assert work.cancelled() and not old_leader.is_leader

        await new_leader._release_leadership()
        await old_leader._release_leadership()

    run_with_db(scenario)
