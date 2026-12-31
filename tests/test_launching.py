"""
Instances that are not in service yet: the first to go when the group shrinks, not waited for by
an instance refresh when they are of an older version, and not failed because the engine restarts
in the middle of their launch.
"""
import asyncio
import http.server
import threading
import uuid

import ovirtsdk4 as sdk
import pytest

from ovirt_autoscaling import lifecycle, telemetry
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.ovirt import is_outage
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
from tests.test_balancing import activities_of, evaluate, instance, instances_of
from tests.test_refresh import begin, refresh_of, versions


@pytest.fixture(autouse=True)
def fresh_counters():
    telemetry.reset()
    yield
    telemetry.reset()


def failures(operation="launch") -> int:
    return telemetry.FAILURES.value(group="runners", operation=operation)


def with_vms(instances, **kwargs):
    controller = make_controller(**kwargs)
    for n, inst in enumerate(instances):
        controller.ovirt.add_vm(inst.instance_id, f"web-{n}")
    return controller


# ---------------------------------------------------------------------------
# Scale in
# ---------------------------------------------------------------------------

@requires_db
def test_a_shrinking_group_gives_up_its_launches_before_a_working_instance():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
            await crud.update_autoscaling_group(db, group.id, {"termination_notice_seconds": 120})
            working = await make_instance(db, group, provisioned_ago=60)
            older = await make_instance(db, group, provisioned=False, created_ago=9)
            newer = await make_instance(db, group, provisioned=False, created_ago=5)
        controller = with_vms([working, older, newer])
        await evaluate(controller, group)

        assert sorted(controller.ovirt.destroyed) == sorted([str(older.instance_id), str(newer.instance_id)])
        left = await instances_of(group)
        assert [(i.instance_id, i.lifecycle_state) for i in left] == [(working.instance_id, lifecycle.IN_SERVICE)]
        assert failures() == 0  # given up, not failed
        assert ("terminate", "Successful") in await activities_of(group)

    run_with_db(scenario)


@requires_db
def test_the_newest_launch_goes_first_and_protected_or_returning_instances_stay():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=4, scaling_mode="manual")
            working = await make_instance(db, group)
            # it left standby: Pending, but it has been in service
            returning = await make_instance(db, group, lifecycle_state=lifecycle.PENDING)
            protected = await make_instance(db, group, provisioned=False, created_ago=1, protected=True)
            older = await make_instance(db, group, provisioned=False, created_ago=9)
            newer = await make_instance(db, group, provisioned=False, created_ago=5)
        controller = with_vms([working, returning, protected, older, newer])
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert controller.ovirt.destroyed == [str(newer.instance_id)]
        assert (await instance(working.instance_id)).status == "up"
        assert (await instance(returning.instance_id)).status == "up"

    run_with_db(scenario)


@requires_db
def test_a_working_instance_is_not_drained_while_a_vm_without_a_row_is_being_created():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
            working = await make_instance(db, group)
        controller = with_vms([working])
        controller._creating[str(group.id)] = 1
        await evaluate(controller, group)
        assert (await instance(working.instance_id)).lifecycle_state == lifecycle.IN_SERVICE

        controller._creating[str(group.id)] = 0
        async with get_db() as db:
            created = await make_instance(db, group, provisioned=False, created_ago=0)
        controller.ovirt.add_vm(created.instance_id, "web-new")
        await evaluate(controller, group)
        assert controller.ovirt.destroyed == [str(created.instance_id)]
        assert (await instance(working.instance_id)).lifecycle_state == lifecycle.IN_SERVICE

    run_with_db(scenario)


@requires_db
def test_only_an_instance_that_has_not_been_in_service_can_be_cancelled():
    async def scenario():
        controller = make_controller()
        async with get_db() as db:
            group = await make_group(db, desired=1)
            in_service = await make_instance(db, group)
            returning = await make_instance(db, group, lifecycle_state=lifecycle.PENDING)
            failed = await make_instance(db, group, status="failed", provisioned=False)
            waiting = await make_instance(db, group, provisioned=False, lifecycle_state=lifecycle.PENDING_WAIT)
            for inst, expected in ((in_service, False), (returning, False), (failed, False), (waiting, True),
                                   (waiting, False)):
                assert await crud.cancel_instance_launch(db, inst.instance_id, controller.clock()) is expected
            # an interrupted deletion goes on after a restart
            assert [i.instance_id for i in await crud.get_immediate_terminations(db)] == [waiting.instance_id]

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# Instance refresh
# ---------------------------------------------------------------------------

async def two_versions(db, **kwargs):
    lt = await make_launch_template(db)
    await crud.create_launch_template_version(db, lt.id, {"template_id": uuid.uuid4(), "cpu": 4}, None)
    return lt, await make_group(db, launch_template=lt, scaling_mode="manual", **kwargs)


@requires_db
def test_a_refresh_does_not_wait_for_a_launch_of_an_older_version():
    async def scenario():
        async with get_db() as db:
            lt, group = await two_versions(db, version="2", desired=1)
        rid = await begin(group, instance_warmup=0)
        controller = make_controller()
        # its creation began before version 2 was there, its row is written after the refresh started
        controller._creating[str(group.id)] = 1
        await evaluate(controller, group)
        controller._creating[str(group.id)] = 0
        async with get_db() as db:
            late = await make_instance(db, group, provisioned=False, created_ago=0, launch=(lt.id, 1))
        controller.ovirt.add_vm(late.instance_id, "web-late")

        await evaluate(controller, group)
        assert controller.ovirt.destroyed == [str(late.instance_id)]
        assert await versions(group) == [2]
        assert ("launch", "Successful") in await activities_of(group)
        await evaluate(controller, group)
        assert (await refresh_of(rid)).status == lifecycle.REFRESH_SUCCESSFUL
        assert failures() == 0

    run_with_db(scenario)


@requires_db
def test_a_refresh_leaves_the_launches_of_its_version_and_protected_ones():
    async def scenario():
        async with get_db() as db:
            lt, group = await two_versions(db, version="2", desired=2)
            current = await make_instance(db, group, provisioned=False, created_ago=0, launch=(lt.id, 2))
            protected = await make_instance(db, group, provisioned=False, created_ago=0, launch=(lt.id, 1),
                                            protected=True)
        await begin(group, skip_matching=True)
        controller = with_vms([current, protected])
        await evaluate(controller, group)
        assert controller.ovirt.destroyed == []

    run_with_db(scenario)


@requires_db
def test_no_vm_is_created_from_a_version_the_group_has_just_left():
    async def scenario():
        async with get_db() as db:
            lt, group = await two_versions(db, version="1", desired=1)
        controller = make_controller()
        check = controller._check_health

        async def changed_meanwhile(*args):
            async with get_db() as db:
                await crud.update_autoscaling_group(db, group.id, {"launch_template_version": "2"})
            return await check(*args)

        controller._check_health = changed_meanwhile
        await evaluate(controller, group)
        assert controller.ovirt.created == []
        await evaluate(controller, group)
        assert await versions(group) == [2]

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# The engine restarts during a launch
# ---------------------------------------------------------------------------

class RestartingEngine(FakeOVirt):
    """The start of the VM fails, then the engine answers nothing for `silent` requests"""

    def __init__(self, silent, starts=1, error=None):
        super().__init__()
        self.silent, self.starts = silent, starts
        self.error = error or sdk.Error("The response content type 'text/html' isn't the expected XML")

    async def start_vm(self, ovirt_id, ctx):
        if self.starts:
            self.starts -= 1
            raise self.error
        return await super().start_vm(ovirt_id, ctx)

    async def get_vm(self, ovirt_id):
        if self.silent:
            self.silent -= 1
            raise sdk.Error("Failed to read response: Connection refused")
        return await super().get_vm(ovirt_id)


def launching(ovirt, timeout=60.0):
    controller = make_controller(ovirt=ovirt)
    controller.engine_outage_delay, controller.engine_outage_timeout = 0, timeout
    return controller


@requires_db
def test_a_launch_goes_on_after_the_engine_restarted():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = launching(RestartingEngine(silent=3))
        await evaluate(controller, group)
        instances = await instances_of(group)
        assert [i.lifecycle_state for i in instances] == [lifecycle.IN_SERVICE]
        assert len(controller.ovirt.created) == 1 and failures() == 0
        assert controller._bring_ups == {}

    run_with_db(scenario)


@requires_db
@pytest.mark.parametrize("engine, timeout", [
    (dict(silent=10 ** 9), 0.05),                               # it does not come back
    (dict(silent=0, starts=99), 60.0),                          # it answers, but this request never works
    (dict(silent=0, error=sdk.Error("no answer to that")), 60.0),
], ids=["gone", "always failing", "refused"])
def test_a_launch_fails_in_the_end(engine, timeout):
    if "error" in engine:
        engine["error"].code = 409                              # an answer: not repeated
    ovirt = RestartingEngine(**engine)

    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = launching(ovirt, timeout)
        await evaluate(controller, group)
        assert [i.status for i in await instances_of(group)] == ["failed"]
        assert failures() == 1

    run_with_db(scenario)


@requires_db
def test_the_deletion_of_an_instance_ends_its_launch():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
        controller = make_controller()
        starting, starts = asyncio.Event(), []

        async def slow_start(ovirt_id, ctx):
            starts.append(ovirt_id)
            starting.set()
            await asyncio.sleep(3600)

        controller.ovirt.start_vm = slow_start
        await controller.evaluate_and_scale(str(group.id))
        await asyncio.wait_for(starting.wait(), 10)
        inst = (await instances_of(group))[0]
        controller.is_leader = True
        async with get_db() as db:
            await crud.request_instance_termination(db, inst.instance_id, "immediate", False)
        assert controller.terminate_instance(str(inst.instance_id))
        await asyncio.wait_for(settle(controller), 10)
        assert controller.ovirt.destroyed == starts == [str(inst.instance_id)]
        assert await instances_of(group) == [] and failures() == 0

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# What the SDK makes of the answers of an engine
# ---------------------------------------------------------------------------

HTML = b"<html><head><title>Error</title></head><body>404 - Not Found</body></html>"
FAULT = b"<fault><reason>Operation Failed</reason><detail>[Cannot do it]</detail></fault>"


@pytest.mark.parametrize("status, content_type, body, outage, missing", [
    (404, "text/html;charset=UTF-8", HTML, True, False),        # the engine is starting
    (503, "text/html; charset=iso-8859-1", HTML, True, False),  # Apache without the engine
    (503, "application/xml", b"", True, False),
    (404, "application/xml", b"", False, True),                 # the VM does not exist
    (404, None, b"", False, True),
    (409, "application/xml", FAULT, False, False),
])
def test_the_404_of_a_starting_engine_does_not_mean_that_the_vm_is_gone(status, content_type, body, outage, missing):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(status)
            if content_type:
                self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    connection = sdk.Connection(url=f"http://127.0.0.1:{server.server_port}/ovirt-engine/api", token="t")
    try:
        with pytest.raises(sdk.Error) as raised:
            connection.system_service().vms_service().vm_service("1").get()
    finally:
        connection.close(logout=False)
        server.shutdown()
        server.server_close()
    assert is_outage(raised.value) is outage
    assert isinstance(raised.value, sdk.NotFoundError) is missing
