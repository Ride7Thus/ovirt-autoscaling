"""
Suspended processes of a group (AWS SuspendProcesses): ReplaceUnhealthy and HealthCheck. The
case they are for: the storage hangs, oVirt pauses every control plane node at once, and the
group must not delete them with their etcd data.
"""
import uuid
from unittest.mock import AsyncMock

import pytest

from ovirt_autoscaling import config
from ovirt_autoscaling.db import crud, lb_crud, refresh_crud
from ovirt_autoscaling.db.database import get_db
from tests.conftest import FakeProvider, make_controller, make_group, make_instance, requires_db, run_with_db, settle
from tests.test_affinity import controller_with, cycles_until, group_on_all_hosts, run_cycle
from tests.test_api_lifecycle import api
from tests.test_balancing import attach, evaluate, instance, instances_of, lb_group, start
from tests.test_refresh import begin

pytestmark = requires_db

REPLACE = "ReplaceUnhealthy"
CHECK = "HealthCheck"


async def change(group, *processes, suspend=True, reason=None):
    async with get_db() as db:
        return (await crud.change_processes(db, group.id, suspend=suspend, processes=list(processes),
                                            reason=reason))[1]


async def resume(group, *processes):
    return await change(group, *processes, suspend=False)


async def checks(controller, group, times=1):
    """So many health checks; the health of the instances after them"""
    for _ in range(times):
        controller.clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
        await evaluate(controller, group)
    return [i.health_status for i in await instances_of(group)]


def set_status(controller, instances, status):
    for inst in instances:
        controller.ovirt.vms[str(inst.instance_id)].status = status


def untouched(controller) -> bool:
    return not controller.ovirt.created and not controller.ovirt.destroyed


def test_paused_vms_survive_and_are_healthy_again_once_they_run():
    async def scenario():
        group, instances = await lb_group(n=3, desired=3, grace=0, suspended=[REPLACE])
        controller, _, _ = start(instances)
        set_status(controller, instances, "paused")
        assert await checks(controller, group, 5) == ["Unhealthy"] * 3
        assert untouched(controller)
        assert {i.lifecycle_state for i in await instances_of(group)} == {"InService"}
        warnings = [e for e in controller.ovirt.events if "3 unhealthy instance(s) are not replaced" in e]
        assert len(warnings) == 1                             # throttled
        assert not any("is replaced" in e for e in controller.ovirt.events)

        set_status(controller, instances, "up")
        assert await checks(controller, group) == ["Unhealthy"] * 3     # one good check is not enough
        set_status(controller, instances[:1], "paused")
        assert await checks(controller, group) == ["Unhealthy", "Healthy", "Healthy"]
        set_status(controller, instances[:1], "up")
        assert await checks(controller, group, 2) == ["Healthy"] * 3
        assert (await instance(instances[0].instance_id)).health_status_source is None

        assert await resume(group) == [REPLACE]
        assert await checks(controller, group, 3) == ["Healthy"] * 3
        assert untouched(controller)

    run_with_db(scenario)


def test_vms_that_did_not_come_back_are_replaced_after_the_resumption():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, suspended=[REPLACE])
        controller, _, _ = start(instances)
        set_status(controller, instances, "paused")
        assert await checks(controller, group, 3) == ["Unhealthy"] * 2
        await resume(group, REPLACE)
        await evaluate(controller, group)
        assert {i.status for i in await instances_of(group)
                if i.instance_id in {x.instance_id for x in instances}} <= {"terminating"}
        await evaluate(controller, group)
        assert set(controller.ovirt.destroyed) == {str(i.instance_id) for i in instances}

    run_with_db(scenario)


def test_the_resumption_checks_the_instances_before_it_replaces_them():
    """The VMs run again, but no health check has seen it yet"""
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, suspended=[REPLACE])
        controller, _, _ = start(instances)
        set_status(controller, instances, "paused")
        assert await checks(controller, group, 3) == ["Unhealthy"] * 2
        set_status(controller, instances[:1], "up")
        await resume(group)
        await evaluate(controller, group)                     # right away, not after the interval
        now = {i.instance_id: i for i in await instances_of(group)}
        assert now[instances[0].instance_id].lifecycle_state == "InService"
        assert now[instances[1].instance_id].status == "terminating"
        await evaluate(controller, group)                     # between two checks
        assert controller.ovirt.destroyed == [str(instances[1].instance_id)]
        await checks(controller, group)
        assert (await instance(instances[0].instance_id)).health_status == "Healthy"

    run_with_db(scenario)


def test_the_mark_of_set_health_stays():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, suspended=[REPLACE])
        controller, _, clock = start(instances)
        async with get_db() as db:
            await lb_crud.set_health(db, instances[0].instance_id, "Unhealthy", False, clock())
        assert await checks(controller, group, 4) == ["Unhealthy", "Healthy"]
        assert untouched(controller)

        # one a health check marked before
        set_status(controller, instances[1:], "paused")
        await checks(controller, group, 2)
        async with get_db() as db:
            marked = await lb_crud.set_health(db, instances[1].instance_id, "Unhealthy", False, clock())
        assert marked.health_status_source == "api" and "paused" in marked.health_status_reason
        set_status(controller, instances[1:], "up")
        assert await checks(controller, group, 3) == ["Unhealthy"] * 2

        await resume(group)
        await evaluate(controller, group)
        assert {i.status for i in await instances_of(group) if i.health_status == "Unhealthy"} == {"terminating"}

    run_with_db(scenario)


def test_the_health_check_suspended():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0)
        controller, _, clock = start(instances)
        set_status(controller, instances, "down")
        assert await checks(controller, group) == ["Healthy"] * 2       # the first of two
        await change(group, CHECK)
        assert await checks(controller, group, 4) == ["Healthy"] * 2
        await resume(group, CHECK)
        assert await checks(controller, group) == ["Healthy"] * 2       # counted from the start again

        await change(group, CHECK)
        async with get_db() as db:
            await lb_crud.set_health(db, instances[0].instance_id, "Unhealthy", False, clock())
        await evaluate(controller, group)                               # replaced all the same
        assert (await instance(instances[0].instance_id)).status == "terminating"

    run_with_db(scenario)


def test_a_member_in_error_is_healthy_again_with_its_monitor():
    async def scenario():
        group, instances = await lb_group(n=1, desired=1, min_size=1, grace=0, health_check="lb", suspended=[REPLACE])
        provider = FakeProvider()
        await attach(provider, group, monitor=True)
        controller, provider, _ = start(instances, provider)
        await evaluate(controller, group)
        errors = {str(instances[0].instance_id): ["p1"]}

        async def member_errors(gid):
            if errors is None:
                raise RuntimeError("503")
            return errors

        controller.lb.member_errors = member_errors
        assert await checks(controller, group) == ["Unhealthy"]
        errors = None                                          # not known is not good
        assert await checks(controller, group, 3) == ["Unhealthy"]
        errors = {}
        assert await checks(controller, group, 2) == ["Healthy"]
        assert untouched(controller)

    run_with_db(scenario)


def test_what_goes_on_while_it_is_suspended():
    """An instance removed via the API is made up for, and an instance refresh replaces an unhealthy one"""
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, suspended=[REPLACE])
        controller, _, clock = start(instances)
        first, second = (str(i.instance_id) for i in instances)
        async with get_db() as db:
            await lb_crud.set_health(db, second, "Unhealthy", False, clock())
            await crud.request_instance_termination(db, first, "drain", False)
        for _ in range(3):
            await evaluate(controller, group)
        assert controller.ovirt.destroyed == [first] and len(controller.ovirt.created) == 1

        await begin(group, min_healthy_percentage=100, max_healthy_percentage=200, instance_warmup=0)
        for _ in range(20):
            await checks(controller, group)
            async with get_db() as db:
                if await refresh_crud.active_refresh(db, group.id) is None:
                    break
        else:
            raise AssertionError("the refresh did not end")
        await evaluate(controller, group)
        assert second in controller.ovirt.destroyed

    run_with_db(scenario)


def test_a_refresh_takes_the_unhealthy_instance_before_the_healthy_ones():
    async def scenario():
        group, instances = await lb_group(n=3, desired=3, grace=0, suspended=[REPLACE])
        controller, _, clock = start(instances)
        newest = (await instances_of(group))[-1]
        async with get_db() as db:
            await lb_crud.set_health(db, newest.instance_id, "Unhealthy", False, clock())
        await begin(group, min_healthy_percentage=90, max_healthy_percentage=100, instance_warmup=0)
        await evaluate(controller, group)
        leaving = [i.instance_id for i in await instances_of(group) if i.status == "terminating"]
        assert leaving == [newest.instance_id]

    run_with_db(scenario)


def test_the_maximum_lifetime_takes_no_healthy_instance_out_meanwhile():
    async def scenario():
        group, instances = await lb_group(n=3, desired=3, provisioned_ago=3 * 24 * 60, grace=0, suspended=[REPLACE])
        controller, _, clock = start(instances)
        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"max_instance_lifetime": 86400})
            await lb_crud.set_health(db, instances[0].instance_id, "Unhealthy", False, clock())
        await checks(controller, group, 2)
        assert untouched(controller)
        async with get_db() as db:
            await lb_crud.set_health(db, instances[0].instance_id, "Healthy", False, clock())
        await checks(controller, group)
        assert [i.status for i in await instances_of(group)].count("terminating") == 1

    run_with_db(scenario)


@pytest.mark.parametrize("started", [False, True], ids=["before", "while the replacement waits"])
def test_a_hard_rule_does_not_make_it_leave(started):
    """A VM of the group on every host: the unhealthy one would leave before its replacement"""
    async def scenario():
        controller = controller_with()
        group = await group_on_all_hosts(controller, maintenance=(100, 200))
        sick = (await instances_of(group))[0]
        make_way = controller._make_way
        if started:  # not yet: it may leave in the cycle that launches its replacement, before the suspension
            controller._make_way = AsyncMock(return_value=False)
        else:
            await change(group, REPLACE)
        set_status(controller, [sick], "paused")
        for _ in range(2):
            controller.clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
            await run_cycle(controller, group)
        assert (await instance(sick.instance_id)).health_status == "Unhealthy"
        [*waiting] = [i for i in await instances_of(group) if i.placement_reason]
        assert len(waiting) == started
        if started:
            await change(group, REPLACE)
            controller._make_way = make_way
        for _ in range(4):
            controller.clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
            await run_cycle(controller, group)
        # the replacement that waited has gone, the unhealthy one has not
        assert controller.ovirt.destroyed == [str(i.instance_id) for i in waiting]
        assert len(await instances_of(group)) == 3

        set_status(controller, [sick], "up")
        for _ in range(3):
            controller.clock.advance(config.HEALTH_CHECK_INTERVAL + 1)
            await run_cycle(controller, group)
        assert (await instance(sick.instance_id)).health_status == "Healthy"
        await resume(group)
        await cycles_until(controller, group, serving=3)
        assert str(sick.instance_id) not in controller.ovirt.destroyed

    run_with_db(scenario)


def test_a_replacement_that_can_start_goes_on():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, maintenance=(100, 200))
        controller, _, clock = start(instances)
        old = instances[0]
        async with get_db() as db:
            await lb_crud.set_health(db, old.instance_id, "Unhealthy", False, clock())
            replacement = await make_instance(db, group, status="image_locked", provisioned=False)
            replacement.replacement_of = old.instance_id
            await db.commit()
        controller.ovirt.add_vm(replacement.instance_id, "web-new")
        await change(group, REPLACE)
        await evaluate(controller, group)
        assert untouched(controller)
        await controller.recover_inflight_instances()
        await settle(controller)
        assert (await instance(replacement.instance_id)).lifecycle_state == "InService"
        assert (await instance(old.instance_id)).status == "terminating"

    run_with_db(scenario)


def test_another_controller_keeps_to_it():
    async def scenario():
        group, instances = await lb_group(desired=2, grace=0, suspended=[REPLACE])
        controller, _, _ = start(instances)
        set_status(controller, instances, "down")
        await checks(controller, group, 2)
        other = make_controller(ovirt=controller.ovirt, clock=controller.clock, provider=FakeProvider())
        assert await checks(other, group, 3) == ["Unhealthy"] * 2
        assert untouched(other)
        metrics = other.render_metrics()
        assert f'ovirt_autoscaler_group_suspended_processes{{group="{group.name}",process="ReplaceUnhealthy"}} 1' \
            in metrics
        assert f'ovirt_autoscaler_group_suspended_processes{{group="{group.name}",process="HealthCheck"}} 0' in metrics

    run_with_db(scenario)


def test_the_api_suspends_and_resumes(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            group = await make_group(db)
        url = f"/groups/{group.id}"
        assert (await client.get(url)).json()["suspended_processes"] == []

        resp = await client.post(f"{url}/suspend-processes", json={"processes": [REPLACE], "reason": "etcd"})
        assert resp.status_code == 200
        [first] = resp.json()["suspended_processes"]
        assert (first["process"], first["reason"]) == (REPLACE, "etcd") and first["suspended_at"].endswith("Z")
        # again: no error, suspended since the first time
        resp = await client.post(f"{url}/suspend-processes", json={"processes": [REPLACE]})
        assert resp.json()["suspended_processes"] == [first]
        # none given: all of them
        resp = await client.post(f"{url}/suspend-processes", json={"reason": "maintenance"})
        assert [(p["process"], p["reason"]) for p in resp.json()["suspended_processes"]] == [
            (CHECK, "maintenance"), (REPLACE, "maintenance")]
        resp = await client.post(f"{url}/resume-processes", json={"processes": [CHECK]})
        assert [p["process"] for p in resp.json()["suspended_processes"]] == [REPLACE]
        assert (await client.patch(url, json={"max_size": 9})).json()["suspended_processes"] == resp.json()[
            "suspended_processes"]
        for _ in range(2):
            resp = await client.post(f"{url}/resume-processes", json={})
            assert resp.status_code == 200 and resp.json()["suspended_processes"] == []
        await settle(controller)
        said = [e.split("] ", 1)[1] for e in controller.ovirt.events]
        assert [e for e in said if "via the API" in e] == [
            "ReplaceUnhealthy suspended via the API: etcd", "HealthCheck suspended via the API: maintenance",
            "HealthCheck resumed via the API", "ReplaceUnhealthy resumed via the API"]

        for body in ({"processes": ["Launch"]}, {"processes": [REPLACE], "reason": "x" * 256}):
            assert (await client.post(f"{url}/suspend-processes", json=body)).status_code == 422
        for action in ("suspend-processes", "resume-processes"):
            assert (await client.post(f"/groups/{uuid.uuid4()}/{action}", json={})).status_code == 404
        await client.delete(url)
        for action in ("suspend-processes", "resume-processes"):
            assert (await client.post(f"{url}/{action}", json={})).status_code == 409

    api(scenario, monkeypatch)


def test_a_group_is_created_with_suspended_processes(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            other = await make_group(db, name="other")
        body = {"name": "masters", "launch_template_id": str(other.launch_template_id),
                "cluster_configuration_profile_id": str(other.cluster_configuration_profile_id),
                "min_size": 3, "max_size": 3, "desired_capacity": 3, "naming_template": "cp",
                "suspended_processes": [{"process": REPLACE, "reason": "etcd"}]}
        resp = await client.post("/groups", json=body)
        assert resp.status_code == 201, resp.text
        [suspended] = resp.json()["suspended_processes"]
        assert (suspended["process"], suspended["reason"]) == (REPLACE, "etcd") and suspended["suspended_at"]
        for wrong in ([{"process": "Terminate"}], [{"process": REPLACE}, {"process": REPLACE}], [REPLACE]):
            resp = await client.post("/groups", json=body | {"name": "x", "suspended_processes": wrong})
            assert resp.status_code == 422

    api(scenario, monkeypatch)


def test_set_health_says_that_it_is_not_replaced(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            group = await make_group(db, suspended=[REPLACE])
            inst = await make_instance(db, group)
        resp = await client.post(f"/instances/{inst.instance_id}/set-health",
                                 json={"health_status": "Unhealthy", "should_respect_grace_period": False})
        assert resp.json()["health_status_source"] == "api"
        await settle(controller)
        [event] = controller.ovirt.events
        assert "not replaced while ReplaceUnhealthy is suspended" in event

    api(scenario, monkeypatch)
