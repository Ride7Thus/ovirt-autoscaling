"""
Stage 8 in the controller: lifecycle hooks, the termination notice (on a fake clock), scale-in
protection, the order of scale in, scaling activities and group notifications.
The messages are recorded by FakeDispatcher; the channels are tested in test_notifications.py.
"""
import pytest

from ovirt_autoscaling import config, lifecycle
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.database import get_db
from tests.conftest import (
    FakeClock,
    FakeMetrics,
    make_controller,
    make_group,
    make_instance,
    make_launch_template,
    requires_db,
    run_with_db,
    settle,
)

pytestmark = requires_db

API_URL = "https://engine.test/ovirt-autoscaling-api"
ALL_EVENTS = list(lifecycle.EVENTS)


@pytest.fixture(autouse=True)
def public_url(monkeypatch):
    monkeypatch.setattr(config, "API_PUBLIC_URL", API_URL)


async def instances_of(group):
    async with get_db() as db:
        return sorted(await crud.get_instances_by_group(db, group.id), key=lambda i: i.created_at)


async def activities_of(group):
    async with get_db() as db:
        return [(a.activity, a.status) for a in reversed(await lc.list_activities(db, group.id))]


async def hooked_group(*, transition, default_result="ABANDON", heartbeat=300, target=True, events=(), **group):
    """A group with a lifecycle hook 'hook' (sending to the target 'hooks' when target)"""
    async with get_db() as db:
        grp = await make_group(db, **group)
        hook_target = None
        if target or events:
            hook_target = await lc.create_target(db, {"name": "hooks", "type": "webhook", "url": "http://hooks.test/"})
        await lc.create_hook(db, grp.id, {
            "name": "hook", "transition": transition, "default_result": default_result,
            "heartbeat_timeout": heartbeat, "notification_target_id": hook_target.id if target else None,
            "notification_metadata": "meta",
        })
        if events:
            await lc.put_group_notification(db, grp.id, hook_target.id, list(events))
    return grp


def vm_named(controller, inst):
    vm = controller.ovirt.vms.get(str(inst.instance_id))
    return vm.name if vm else None


# ---------------------------------------------------------------------------
# Launching hooks
# ---------------------------------------------------------------------------

def test_launching_hook_continue_puts_the_instance_in_service():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, desired=1, min_size=0, events=ALL_EVENTS)
        clock = FakeClock()
        controller = make_controller(clock=clock)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [inst] = await instances_of(group)
        assert (inst.lifecycle_state, inst.provisioned) == ("Pending:Wait", False)

        [(target, message)] = controller.dispatcher.sent
        token = message["LifecycleActionToken"]
        assert target == "hooks"
        assert message["LifecycleTransition"] == lifecycle.LAUNCHING
        assert (message["Origin"], message["Destination"]) == ("EC2", "AutoScalingGroup")
        assert message["EC2InstanceId"] == str(inst.instance_id) and message["VmName"] == vm_named(controller, inst)
        assert message["NotificationMetadata"] == "meta" and message["IpAddresses"] == ["10.0.0.10"]
        assert message["Tags"] == {"team": "ci"}
        assert message["CompleteUrl"] == f"{API_URL}/v2/lifecycle-actions/{token}/complete"
        assert message["InstanceToken"] == inst.instance_token and inst.instance_token
        async with get_db() as db:
            [action] = await lc.actions_of_instance(db, inst.instance_id)
            assert action.notified_at is not None  # delivered: not sent again after a restart
            await lc.complete_action(db, token, "CONTINUE", clock())

        await controller.process_lifecycle_actions()
        await settle(controller)
        [inst] = await instances_of(group)
        assert (inst.lifecycle_state, inst.provisioned) == ("InService", True)
        assert controller.dispatcher.events("hooks")[1:] == [lifecycle.LAUNCH]
        assert await activities_of(group) == [("launch", "Successful")]
        # the oVirt event of the new VM comes once its hooks complete, linked to the VM
        (event,) = [e for e in controller.ovirt.events if "is in service" in e]
        assert vm_named(controller, inst) in event
        assert controller.ovirt.event_vms[event] == str(inst.instance_id)

    run_with_db(scenario)


def test_launching_hook_abandon_deletes_the_vm_and_the_group_launches_another():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, desired=1, min_size=0, events=ALL_EVENTS)
        clock = FakeClock()
        controller = make_controller(clock=clock)
        controller.is_leader = True

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [first] = await instances_of(group)
        async with get_db() as db:
            await lc.complete_instance_action(db, first.instance_id, None, "ABANDON", clock())
        await controller.process_lifecycle_actions()
        await settle(controller)

        assert controller.ovirt.destroyed == [str(first.instance_id)]
        assert await instances_of(group) == []
        assert lifecycle.LAUNCH_ERROR in controller.dispatcher.events("hooks")

        clock.advance(1)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [second] = await instances_of(group)
        assert second.instance_id != first.instance_id and second.lifecycle_state == "Pending:Wait"
        statuses = [status for activity, status in await activities_of(group) if activity == "launch"]
        assert statuses == ["Failed", "InProgress"]

    run_with_db(scenario)


def test_heartbeat_timeout_applies_the_default_result_and_heartbeats_extend_it():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, default_result="CONTINUE", heartbeat=60,
                                   target=False, desired=1, min_size=0)
        clock = FakeClock()
        controller = make_controller(clock=clock)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [inst] = await instances_of(group)
        assert controller.dispatcher.sent == []  # a hook without target waits for the API
        async with get_db() as db:
            [action] = await lc.actions_of_instance(db, inst.instance_id)

        clock.advance(30)
        async with get_db() as db:
            beat = await lc.heartbeat(db, action.token, clock())
        assert beat.expires_at == clock() + (beat.expires_at - clock())  # aware, comparable
        assert (beat.expires_at - clock()).total_seconds() == 60

        clock.advance(59)
        await controller.process_lifecycle_actions()
        assert (await instances_of(group))[0].lifecycle_state == "Pending:Wait"

        clock.advance(2)
        await controller.process_lifecycle_actions()
        await settle(controller)
        [inst] = await instances_of(group)
        assert inst.lifecycle_state == "InService"
        async with get_db() as db:
            [action] = await lc.actions_of_instance(db, inst.instance_id)
        assert (action.result, action.completed_by) == ("CONTINUE", "timeout")

    run_with_db(scenario)


def test_no_heartbeat_moves_an_action_past_its_global_timeout():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, heartbeat=30, target=False, desired=1, min_size=0)
        clock = FakeClock()
        controller = make_controller(clock=clock)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [inst] = await instances_of(group)
        async with get_db() as db:
            [action] = await lc.actions_of_instance(db, inst.instance_id)
            assert (action.global_timeout_at - action.started_at).total_seconds() == 100 * 30
            clock.advance(100 * 30 - 10)
            beat = await lc.heartbeat(db, action.token, clock())
            assert beat.expires_at == action.global_timeout_at
            await lc.complete_action(db, action.token, "CONTINUE", clock())
            with pytest.raises(crud.Conflict):
                await lc.heartbeat(db, action.token, clock())
            with pytest.raises(LookupError):
                await lc.complete_action(db, "no-such-token", "CONTINUE", clock())

    run_with_db(scenario)


def test_resent_after_a_restart_when_not_delivered():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, desired=1, min_size=0)
        controller = make_controller(clock=FakeClock())
        controller.dispatcher.send = lambda *args, **kwargs: None  # lost: the controller stopped
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        restarted = make_controller()
        restarted.ovirt = controller.ovirt
        await restarted.recover_inflight_instances()  # Pending:Wait is not brought up again
        await restarted.resend_lifecycle_messages()
        await settle(restarted)
        assert restarted.dispatcher.events() == [lifecycle.LAUNCHING]
        assert len(controller.ovirt.created) == 1

    run_with_db(scenario)


def test_deleting_a_hook_abandons_its_launching_actions():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, desired=1, min_size=0)
        clock = FakeClock()
        controller = make_controller(clock=clock)
        controller.is_leader = True
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        async with get_db() as db:
            [hook] = await lc.list_hooks(db, group.id)
            await lc.delete_hook(db, hook.id, clock())
        await controller.process_lifecycle_actions()
        await settle(controller)
        assert len(controller.ovirt.destroyed) == 1 and await instances_of(group) == []

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# Terminating hooks, termination notice
# ---------------------------------------------------------------------------

def test_terminating_hook_waits_then_the_vm_is_deleted():
    async def scenario():
        group = await hooked_group(transition=lifecycle.TERMINATING_TRANSITION, desired=1, events=ALL_EVENTS)
        async with get_db() as db:
            instances = [await make_instance(db, group) for _ in range(2)]
        clock = FakeClock()
        controller = make_controller(clock=clock)
        for inst in instances:
            controller.ovirt.add_vm(inst.instance_id, f"web-{str(inst.id)[-6:]}")

        await controller.evaluate_and_scale(str(group.id))   # scale in: Terminating
        await controller.evaluate_and_scale(str(group.id))   # the hook: Terminating:Wait
        await settle(controller)
        leaving = [i for i in await instances_of(group) if i.status == "terminating"]
        assert [i.lifecycle_state for i in leaving] == ["Terminating:Wait"]
        [message] = [m for _, m in controller.dispatcher.sent if m.get("LifecycleTransition")]
        assert message["LifecycleTransition"] == lifecycle.TERMINATING_TRANSITION
        assert (message["Origin"], message["Destination"]) == ("AutoScalingGroup", "EC2")
        assert "InstanceToken" not in message

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == []  # still waiting

        async with get_db() as db:
            await lc.complete_action(db, message["LifecycleActionToken"], "CONTINUE", clock())
        await controller.process_lifecycle_actions()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == [str(leaving[0].instance_id)]
        assert lifecycle.TERMINATE in controller.dispatcher.events("hooks")
        assert ("terminate", "Successful") in await activities_of(group)

    run_with_db(scenario)


async def notice_group(**kwargs):
    group = await hooked_group(transition=lifecycle.TERMINATING_TRANSITION, target=False, events=ALL_EVENTS,
                               desired=1, notice=120, **kwargs)
    async with get_db() as db:
        await lc.delete_hook(db, (await lc.list_hooks(db, group.id))[0].id, FakeClock()())
        instances = [await make_instance(db, group) for _ in range(2)]
    return group, instances


def name_all(controller, instances):
    for inst in instances:
        controller.ovirt.add_vm(inst.instance_id, f"web-{str(inst.id)[-6:]}")


def test_termination_notice_warns_and_nothing_is_deleted_before_its_time():
    async def scenario():
        group, instances = await notice_group()
        clock = FakeClock()
        controller = make_controller(clock=clock)
        name_all(controller, instances)

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [leaving] = [i for i in await instances_of(group) if i.status == "terminating"]
        assert leaving.lifecycle_state == "InService:TerminationNotice"
        assert (leaving.termination_time - clock()).total_seconds() == 120
        [warning] = [m for _, m in controller.dispatcher.sent if m.get("Event") == lifecycle.TERMINATION_WARNING]
        assert warning["detail-type"] == "EC2 Instance Termination Warning"
        assert warning["detail"]["instance-id"] == str(leaving.instance_id)
        assert warning["detail"]["instance-action"] == "terminate"
        assert warning["detail"]["termination-time"].startswith(leaving.termination_time.strftime("%Y-%m-%dT%H:%M"))

        clock.advance(119)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == []  # the VM still works

        clock.advance(2)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == [str(leaving.instance_id)]
        assert await activities_of(group) == [("terminate", "Successful")]

    run_with_db(scenario)


def test_termination_notice_survives_a_restart_of_the_controller():
    async def scenario():
        group, instances = await notice_group()
        clock = FakeClock()
        controller = make_controller(clock=clock)
        name_all(controller, instances)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        later = FakeClock()
        later.now = clock() + __import__("datetime").timedelta(seconds=60)
        restarted = make_controller(ovirt=controller.ovirt, clock=later)
        await restarted.evaluate_and_scale(str(group.id))
        await settle(restarted)
        assert controller.ovirt.destroyed == []  # 60 s left: the time is read from the DB

        later.advance(61)
        await restarted.evaluate_and_scale(str(group.id))
        await settle(restarted)
        assert len(controller.ovirt.destroyed) == 1
        assert restarted.dispatcher.events().count(lifecycle.TERMINATION_WARNING) == 0  # not warned twice

    run_with_db(scenario)


def test_termination_notice_is_cancelled_when_the_capacity_is_needed_again():
    async def scenario():
        group, instances = await notice_group()
        clock = FakeClock()
        controller = make_controller(clock=clock)
        name_all(controller, instances)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        async with get_db() as db:
            await crud.set_desired_capacity(db, group.id, 2)
        clock.advance(30)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)

        assert [i.lifecycle_state for i in await instances_of(group)] == ["InService", "InService"]
        assert controller.ovirt.created == [] and controller.ovirt.destroyed == []
        assert controller.dispatcher.events("hooks")[-1] == lifecycle.TERMINATION_WARNING_CANCELLED
        assert await activities_of(group) == [("terminate", "Cancelled")]

    run_with_db(scenario)


def test_a_removal_requested_via_the_api_is_not_cancelled_by_the_capacity():
    async def scenario():
        group, instances = await notice_group()
        clock = FakeClock()
        controller = make_controller(clock=clock)
        name_all(controller, instances)
        async with get_db() as db:
            await crud.set_desired_capacity(db, group.id, 2)
            inst = await crud.request_instance_termination(db, instances[0].instance_id, "drain", False, now=clock())
            group = await crud.get_autoscaling_group(db, group.id)
        assert inst.lifecycle_state == "InService:TerminationNotice"
        await controller.on_termination_requested(inst, group)
        assert controller.dispatcher.events("hooks") == [lifecycle.TERMINATION_WARNING]

        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert len(controller.ovirt.created) == 1  # a replacement instead
        assert (await instances_of(group))[0].lifecycle_state == "InService:TerminationNotice"

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# Scale in: protection, launch template versions
# ---------------------------------------------------------------------------

def test_instances_protected_from_scale_in_are_kept():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1)
            protected = [await make_instance(db, group, protected=True) for _ in range(2)]
            plain = await make_instance(db, group)
        controller = make_controller()
        name_all(controller, protected + [plain])

        for _ in range(3):
            await controller.evaluate_and_scale(str(group.id))
            await settle(controller)
        assert controller.ovirt.destroyed == [str(plain.instance_id)]
        assert len(await instances_of(group)) == 2  # desired 1, but both are protected

    run_with_db(scenario)


def test_new_instances_of_a_group_get_its_protection():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, min_size=0, protect_new=True)
        controller = make_controller()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [inst] = await instances_of(group)
        assert inst.protected_from_scale_in and inst.lifecycle_state == "InService"

    run_with_db(scenario)


def test_scale_in_takes_an_older_launch_template_version_first():
    async def scenario():
        async with get_db() as db:
            template = await make_launch_template(db)
            await crud.create_launch_template_version(db, template.id, crud.version_data(
                await crud.get_launch_template_version(db, template.id, 1)), None)
            group = await make_group(db, desired=2, launch_template=template, version="$Latest")
            old = await make_instance(db, group, launch=(template.id, 1))
            new = [await make_instance(db, group, launch=(template.id, 2)) for _ in range(2)]
        metrics = FakeMetrics(loads={f"web-{str(old.id)[-6:]}": 95.0})  # the busiest one
        controller = make_controller(metrics=metrics)
        name_all(controller, [old] + new)

        for _ in range(2):  # scale in, then the deletion
            await controller.evaluate_and_scale(str(group.id))
            await settle(controller)
        assert controller.ovirt.destroyed == [str(old.instance_id)]

    run_with_db(scenario)


def test_failed_launch_is_recorded_and_notified():
    async def scenario():
        group = await hooked_group(transition=lifecycle.LAUNCHING, target=False, events=ALL_EVENTS, desired=1,
                                   min_size=0)
        controller = make_controller()
        controller.ovirt.start_ok = False
        controller.start_retries = 1
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        [inst] = await instances_of(group)
        assert inst.status == "failed"
        assert controller.dispatcher.events("hooks") == [lifecycle.LAUNCH_ERROR]
        assert await activities_of(group) == [("launch", "Failed")]

    run_with_db(scenario)


def test_a_vm_gone_from_ovirt_is_notified_as_terminated():
    """No terminating hook runs for it: the client cleans up after the instance on the event"""
    async def scenario():
        group = await hooked_group(transition=lifecycle.TERMINATING, target=False, events=ALL_EVENTS, desired=1)
        async with get_db() as db:
            inst = await make_instance(db, group)
        controller = make_controller()  # the fake oVirt has no VMs

        await controller.cleanup_orphaned_instances()
        await settle(controller)

        assert await instances_of(group) == []
        [(target, message)] = controller.dispatcher.sent
        assert target == "hooks" and message["Event"] == lifecycle.TERMINATE
        assert message["EC2InstanceId"] == str(inst.instance_id)
        assert message["Cause"] == "The VM is gone from oVirt"
        assert await activities_of(group) == [("terminate", "Successful")]

    run_with_db(scenario)
