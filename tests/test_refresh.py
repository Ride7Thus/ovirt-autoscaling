"""
Stage 10 in the controller: instance refresh (batches by the minimum and maximum healthy
percentage, warmup, checkpoints, skip matching, failure and rollback, cancel, restart,
protected instances), the maximum instance lifetime and no scale in during a refresh, on a
fake clock.
"""
import logging
import uuid

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.db import crud, lb_crud, refresh_crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.database import get_db
from tests.conftest import (
    FakeMetrics,
    make_controller,
    make_group,
    make_instance,
    make_launch_template,
    make_rule,
    requires_db,
    run_with_db,
)
from tests.test_balancing import evaluate, instance, instances_of, start

pytestmark = requires_db

WARMUP = 60


async def refresh_group(n=4, desired=4, matching=0, protected=(), **kwargs):
    """A group on version 1 of its launch template, n instances of it (`matching` of them of version 2)"""
    async with get_db() as db:
        lt = await make_launch_template(db)
        await crud.create_launch_template_version(db, lt.id, {"template_id": uuid.uuid4(), "cpu": 4}, None)
        group = await make_group(db, desired=desired, launch_template=lt, version="1", **kwargs)
        instances = [await make_instance(db, group, launch=(lt.id, 2 if k < matching else 1),
                                         protected=k in protected) for k in range(n)]
    return group, lt, instances


async def begin(group, lt=None, version="2", **preferences):
    values = {"min_healthy_percentage": 90, "max_healthy_percentage": 100, "instance_warmup": WARMUP,
              "skip_matching": False, "checkpoint_percentages": None, "checkpoint_delay": 3600,
              "auto_rollback": False, "scale_in_protected_instances": "Ignore"} | preferences
    desired = None if lt is None else {"launch_template_id": lt.id, "launch_template_version": version}
    async with get_db() as db:
        return (await refresh_crud.start_refresh(db, group.id, desired, values)).id


async def refresh_of(refresh_id):
    async with get_db() as db:
        return await refresh_crud.get_refresh(db, refresh_id)


async def group_of(group):
    async with get_db() as db:
        return await crud.get_autoscaling_group(db, group.id)


async def serving(group) -> list:
    return [i for i in await instances_of(group) if i.status not in lifecycle.NOT_SERVING]


async def versions(group) -> list[int]:
    return sorted(i.launch_template_version for i in await serving(group))


async def until_ended(controller, group, clock, refresh_id, step=WARMUP + 1, cycles=30):
    for _ in range(cycles):
        await evaluate(controller, group)
        row = await refresh_of(refresh_id)
        if row.status not in lifecycle.REFRESH_ACTIVE:
            return row
        clock.advance(step)
    raise AssertionError(f"The refresh did not end: {row.status} ({row.status_reason})")


def test_90_100_replaces_one_at_a_time_terminate_first_after_the_warmup():
    async def scenario():
        group, lt, instances = await refresh_group()
        controller, _, clock = start(instances)
        rid = await begin(group, lt)
        assert (await group_of(group)).launch_template_version == "2"      # set at the start

        await evaluate(controller, group)
        row = await refresh_of(rid)
        assert (row.status, row.instances_to_update, row.percentage_complete) == ("InProgress", 3, 25)
        assert sorted(row.instance_ids) == sorted(str(i.instance_id) for i in instances)
        assert (row.target_launch_template_id, row.target_launch_template_version) == (lt.id, 2)
        leaving = [i for i in await instances_of(group) if i.status == "terminating"]
        assert len(leaving) == 1 and len(controller.ovirt.created) == 1   # the gap is filled with version 2
        assert await versions(group) == [1, 1, 1, 2]
        assert all(i.rebalance_recommended_at is not None for i in await serving(group)
                   if i.launch_template_version == 1)

        await evaluate(controller, group)                                 # the new one warms up
        row = await refresh_of(rid)
        assert len(controller.ovirt.created) == 1 and "warming up" in row.status_reason

        row = await until_ended(controller, group, clock, rid)
        assert (row.status, row.percentage_complete, row.instances_to_update) == ("Successful", 100, 0)
        assert row.end_time is not None
        assert await versions(group) == [2, 2, 2, 2] and len(controller.ovirt.created) == 4
        assert all(i.rebalance_recommended_at is None for i in await serving(group))
        assert (await group_of(group)).desired_capacity == 4

    run_with_db(scenario)


def test_50_200_launches_the_replacements_first():
    async def scenario():
        group, lt, instances = await refresh_group()
        controller, _, clock = start(instances)
        rid = await begin(group, lt, min_healthy_percentage=50, max_healthy_percentage=200)

        await evaluate(controller, group)
        current = await instances_of(group)
        new = [i for i in current if i.launch_template_version == 2]
        assert [(i.lifecycle_state, i.replacement_of) for i in new] == [("InService", None)] * 4
        assert sorted(i.status for i in current if i.launch_template_version == 1) == ["terminating"] * 4
        assert (await group_of(group)).desired_capacity == 4
        async with get_db() as db:
            causes = [a.cause for a in await lc.list_activities(db, group.id)
                      if a.activity == lifecycle.ACTIVITY_TERMINATE]
        assert len(causes) == 4 and all(f"as part of instance refresh {rid}" in c for c in causes)

        assert (await refresh_of(rid)).status == "InProgress"             # warming up
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and len(controller.ovirt.created) == 4

    run_with_db(scenario)


def test_the_old_instance_keeps_its_termination_notice_while_the_gap_is_filled():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2, notice=120)
        controller, _, clock = start(instances)
        await begin(group, lt)

        await evaluate(controller, group)
        leaving = [i for i in await instances_of(group) if i.status == "terminating"]
        assert [i.lifecycle_state for i in leaving] == ["InService:TerminationNotice"]
        assert len(controller.ovirt.created) == 1                         # not undrained instead

    run_with_db(scenario)


def test_checkpoints_wait_for_their_delay():
    async def scenario():
        group, lt, instances = await refresh_group()
        controller, _, clock = start(instances)
        rid = await begin(group, lt, min_healthy_percentage=50, instance_warmup=0, checkpoint_percentages=[50, 100],
                          checkpoint_delay=600)

        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 2                         # 50 % of the instances
        await evaluate(controller, group)
        row = await refresh_of(rid)
        assert (row.percentage_complete, row.last_checkpoint) == (50, 50) and row.checkpoint_until is not None
        assert "checkpoint 50%" in row.status_reason

        clock.advance(300)
        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 2
        clock.advance(301)
        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 4
        row = await until_ended(controller, group, clock, rid, step=1)
        assert row.status == "Successful" and row.checkpoint_until is None

    run_with_db(scenario)


def test_skip_matching_leaves_the_instances_already_of_the_version():
    async def scenario():
        group, lt, instances = await refresh_group(matching=2)
        controller, _, clock = start(instances)
        rid = await begin(group, lt, skip_matching=True)

        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and len(row.instance_ids) == 2
        assert len(controller.ovirt.created) == 2 and await versions(group) == [2, 2, 2, 2]

    run_with_db(scenario)


def test_without_a_desired_configuration_the_instances_get_the_one_of_the_group():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2)
        controller, _, clock = start(instances)
        rid = await begin(group)
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and row.rollback_configuration is None
        assert await versions(group) == [1, 1] and len(controller.ovirt.created) == 2

    run_with_db(scenario)


def test_a_failed_launch_fails_the_refresh_and_auto_rollback_restores_the_group():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2)
        controller, _, clock = start(instances)
        controller.start_retries, controller.start_delay = 1, 0
        controller.ovirt.start_ok = False
        rid = await begin(group, lt, min_healthy_percentage=50, max_healthy_percentage=200, auto_rollback=True)

        await evaluate(controller, group)
        row = await refresh_of(rid)
        assert row.status == "RollbackInProgress" and "failed to launch" in row.status_reason
        group_now = await group_of(group)
        assert (group_now.launch_template_id, group_now.launch_template_version) == (lt.id, "1")

        controller.ovirt.start_ok = True
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "RollbackSuccessful"
        assert await versions(group) == [1, 1]
        assert all(i.status == "up" for i in instances_left(await instances_of(group), instances))

    run_with_db(scenario)


def instances_left(current, instances):
    ids = {str(i.instance_id) for i in instances}
    return [i for i in current if str(i.instance_id) in ids]


def test_an_unhealthy_new_instance_fails_the_refresh_without_rollback():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2)
        controller, _, clock = start(instances)
        rid = await begin(group, lt)

        await evaluate(controller, group)
        [new] = [i for i in await serving(group) if i.launch_template_version == 2]
        async with get_db() as db:
            await lb_crud.set_health(db, new.instance_id, "Unhealthy", False, clock())
        await evaluate(controller, group)
        row = await refresh_of(rid)
        assert row.status == "Failed" and "is unhealthy" in row.status_reason
        assert (await group_of(group)).launch_template_version == "2"     # no rollback asked for
        # the instance it did not replace is not scheduled to be any more
        assert all(i.rebalance_recommended_at is None for i in await serving(group))

    run_with_db(scenario)


def test_an_unhealthy_new_instance_with_auto_rollback_replaces_the_new_ones_back():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2)
        controller, _, clock = start(instances)
        rid = await begin(group, lt, auto_rollback=True)

        await evaluate(controller, group)
        clock.advance(WARMUP + 1)
        await evaluate(controller, group)                                 # the second batch
        [first, *_] = [i for i in await serving(group) if i.launch_template_version == 2]
        async with get_db() as db:
            await lb_crud.set_health(db, first.instance_id, "Unhealthy", False, clock())
        await evaluate(controller, group)
        assert (await refresh_of(rid)).status == "RollbackInProgress"

        row = await until_ended(controller, group, clock, rid)
        assert row.status == "RollbackSuccessful"
        assert await versions(group) == [1, 1]

    run_with_db(scenario)


def test_cancel_lets_the_replacements_in_flight_finish_and_keeps_the_configuration():
    async def scenario():
        group, lt, instances = await refresh_group()
        controller, _, clock = start(instances)
        rid = await begin(group, lt)
        await evaluate(controller, group)
        async with get_db() as db:
            assert (await refresh_crud.cancel_refresh(db, rid, clock())).status == "Cancelling"

        await evaluate(controller, group)
        assert (await refresh_of(rid)).status == "Cancelling"            # the new instance warms up
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Cancelled" and row.instances_to_update == 3
        assert len(controller.ovirt.created) == 1 and await versions(group) == [1, 1, 1, 2]
        assert (await group_of(group)).launch_template_version == "2"
        async with get_db() as db:
            try:
                await refresh_crud.cancel_refresh(db, rid, clock())
                raise AssertionError("an ended refresh was cancelled")
            except crud.Conflict:
                pass

    run_with_db(scenario)


def test_a_refresh_goes_on_after_a_restart_of_the_controller():
    async def scenario():
        group, lt, instances = await refresh_group()
        first, provider, clock = start(instances)
        rid = await begin(group, lt)
        await evaluate(first, group)

        again = make_controller(ovirt=first.ovirt, clock=clock, provider=provider)
        row = await until_ended(again, group, clock, rid)
        assert row.status == "Successful" and len(first.ovirt.created) == 4
        assert await versions(group) == [2, 2, 2, 2]

    run_with_db(scenario)


def test_protected_instances_ignored_waited_for_or_refreshed():
    async def scenario():
        group, lt, instances = await refresh_group(n=3, desired=3, protected=(0,))
        protected = str(instances[0].instance_id)
        controller, _, clock = start(instances)

        rid = await begin(group, lt)                                      # Ignore
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and protected not in row.instance_ids
        assert (await instance(protected)).launch_template_version == 1

        rid = await begin(group, lt, scale_in_protected_instances="Wait", skip_matching=True)
        for _ in range(3):
            await evaluate(controller, group)
            clock.advance(WARMUP + 1)
        row = await refresh_of(rid)
        assert row.status == "InProgress" and "scale-in protection" in row.status_reason
        async with get_db() as db:
            await lc.set_protection(db, protected, False)
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and await versions(group) == [2, 2, 2]

    run_with_db(scenario)


def test_refresh_mode_replaces_protected_instances_too():
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2, protected=(0, 1))
        controller, _, clock = start(instances)
        rid = await begin(group, lt, scale_in_protected_instances="Refresh")
        row = await until_ended(controller, group, clock, rid)
        assert row.status == "Successful" and await versions(group) == [2, 2]

    run_with_db(scenario)


def test_instances_past_their_maximum_lifetime_are_replaced_one_batch_at_a_time():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, grace=60)
            instances = [await make_instance(db, group, provisioned_ago=3 * 1440) for _ in range(2)]
            fresh = await make_instance(db, group, provisioned_ago=10)
            await crud.update_autoscaling_group(db, group.id, {"max_instance_lifetime": 86400, "desired_capacity": 3})
        controller, _, clock = start(instances + [fresh])

        await evaluate(controller, group)
        old = [await instance(i.instance_id) for i in instances]
        assert all(i.rebalance_recommended_at is not None for i in old)
        assert sorted(i.status for i in old) == ["terminating", "up"]
        assert (await instance(fresh.instance_id)).rebalance_recommended_at is None
        assert len(controller.ovirt.created) == 1
        async with get_db() as db:
            causes = [a.cause for a in await lc.list_activities(db, group.id)
                      if a.activity == lifecycle.ACTIVITY_TERMINATE]
        assert causes == ["An instance was taken out of service because it reached its maximum instance lifetime"]

        await evaluate(controller, group)                                 # the new one warms up
        assert len(controller.ovirt.created) == 1
        clock.advance(61)
        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 2
        clock.advance(61)
        await evaluate(controller, group)
        assert len(controller.ovirt.created) == 2                         # nothing past its lifetime is left

    run_with_db(scenario)


def test_no_scale_in_by_the_rules_while_a_refresh_is_active(caplog):
    async def scenario():
        group, lt, instances = await refresh_group(n=2, desired=2, min_size=1)
        async with get_db() as db:
            await make_rule(db, group, "cpu", ">", 70)
        controller, _, clock = start(instances)
        controller.metrics = FakeMetrics({"cpu": 2.0})
        rid = await begin(group, lt, min_healthy_percentage=50, instance_warmup=0, checkpoint_percentages=[50, 100])

        await evaluate(controller, group)
        with caplog.at_level(logging.INFO, logger="ovirt_autoscaling.controller.scaling"):
            await evaluate(controller, group)
        assert (await refresh_of(rid)).checkpoint_until is not None
        assert "paused: an instance refresh is in progress" in caplog.text
        assert (await group_of(group)).desired_capacity == 2

    run_with_db(scenario)
