"""
GET /metrics: what the service reports about itself (ovirt_autoscaling/telemetry.py and the
gauges of the controller), the alert rules shipped for it and its documentation.
"""
import asyncio
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import aiohttp
import ovirtsdk4 as sdk
import pytest
from aioresponses import aioresponses

from ovirt_autoscaling import __version__, lifecycle, telemetry
from ovirt_autoscaling.controller.scaling import GroupInfo
from ovirt_autoscaling.db import crud, lb_crud, refresh_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.lb import ProviderClient, ProviderError
from ovirt_autoscaling.metrics.service import PrometheusClient
from ovirt_autoscaling.notifications import DeliveryError, Dispatcher, Target
from ovirt_autoscaling.ovirt import OVirtClient, VmNotFound
from tests.conftest import (
    FakeMetrics,
    make_controller,
    make_group,
    make_instance,
    make_rule,
    requires_db,
    run_with_db,
    settle,
)

DOCS = Path(__file__).resolve().parent.parent / "docs"
LINE = re.compile(r'^ovirt_autoscaler_([a-z_]+)(\{(?:[a-z]+="(?:[^"\\]|\\.)*",?)*\})? (\S+)$')


@pytest.fixture(autouse=True)
def fresh_counters():
    telemetry.reset()
    yield
    telemetry.reset()


def parse(text: str) -> dict[tuple, float]:
    """{(name, label=value, ...): value}; every line has to be well formed"""
    result = {}
    typed = set()
    for line in text.splitlines():
        if line.startswith("#"):
            typed.add(line.split()[2])
            continue
        match = LINE.match(line)
        assert match, line
        name, labels, value = match.groups()
        base = re.sub(r"_(bucket|sum|count)$", "", name)
        assert f"ovirt_autoscaler_{name}" in typed or f"ovirt_autoscaler_{base}" in typed, line
        key = (name, *sorted(re.findall(r'[a-z]+="(?:[^"\\]|\\.)*"', labels or "")))
        assert key not in result, f"twice: {line}"
        result[key] = float(value)
    return result


def value(metrics: dict, name: str, **labels):
    return metrics.get((name, *sorted(f'{k}="{v}"' for k, v in labels.items())))


# ---------------------------------------------------------------------------
# Counters, histograms, reasons
# ---------------------------------------------------------------------------

def test_a_histogram_counts_cumulatively_and_labels_are_escaped():
    telemetry.LAUNCH_DURATION.observe(30, group='a"b\\c')
    telemetry.LAUNCH_DURATION.observe(31, group='a"b\\c')
    telemetry.LAUNCH_DURATION.observe(9999, group='a"b\\c')
    metrics = parse("\n".join(telemetry.render()))
    group = 'a\\"b\\\\c'
    buckets = [value(metrics, "launch_duration_seconds_bucket", group=group, le=le) for le in (30, 60, 3600, "+Inf")]
    assert buckets == [1, 2, 2, 3]
    assert value(metrics, "launch_duration_seconds_count", group=group) == 3
    assert value(metrics, "launch_duration_seconds_sum", group=group) == 10060


def test_wrong_labels_are_a_programming_error():
    with pytest.raises(ValueError):
        telemetry.ACTIONS.inc(group="web")


def test_the_series_of_a_group_go_with_it():
    telemetry.touch_group("web")
    telemetry.touch_group("gone")
    telemetry.FAILURES.inc(group="unassigned", operation="delete")
    telemetry.REQUEST_ERRORS.inc(service="engine", reason="500")
    telemetry.keep_groups({"web"})
    text = "\n".join(telemetry.render())
    assert 'group="web"' in text and 'group="unassigned"' in text and 'reason="500"' in text
    assert "gone" not in text


def engine_error(message, code=None):
    error = sdk.Error(message)
    error.code = code
    return error


@pytest.mark.parametrize("error, reason", [
    (engine_error("Fault reason is ...", 409), "409"),
    (ProviderError("HTTP 500", 500), "500"),
    # pycurl's timeout as the SDK reports it while the engine does not answer
    (engine_error("Failed to read response: [(<pycurl>, 28, 'Operation timed out after 120338 milliseconds')]"),
     "timeout"),
    (asyncio.TimeoutError(), "timeout"),
    (sdk.TimeoutError("x"), "timeout"),
    (engine_error("The response content type 'text/html' isn't the expected JSON"), "connection"),
    (ConnectionRefusedError(), "connection"),
    (aiohttp.ServerDisconnectedError(), "connection"),
    (ProviderError("no JSON", 200), "error"),
    (ValueError("a very long text"), "error"),
])
def test_reasons_are_few(error, reason):
    assert telemetry.reason_of(error) == reason


# ---------------------------------------------------------------------------
# The clients
# ---------------------------------------------------------------------------

def test_engine_requests_are_timed_and_a_missing_object_is_no_error(monkeypatch):
    client = OVirtClient()
    monkeypatch.setattr(client, "_connection", lambda: object())
    monkeypatch.setattr(client, "_reset_connection", lambda conn: None)

    def missing(conn):
        raise sdk.NotFoundError("gone")

    def broken(conn):
        raise engine_error("Failed to read response")

    async def scenario():
        assert await client._run(lambda conn: 1) == 1
        with pytest.raises(sdk.NotFoundError):
            await client._run(missing)
        with pytest.raises(sdk.Error):
            await client._run(broken)          # tried twice
        with pytest.raises(sdk.Error):
            await client._run(broken, retry=False)
        client.close()

    asyncio.run(scenario())
    assert telemetry.REQUEST_DURATION.count(service="engine") == 5
    assert telemetry.REQUEST_ERRORS.value(service="engine", reason="connection") == 3
    assert telemetry.REQUEST_ERRORS.value(service="engine", reason="404") == 0


def test_provider_requests_an_expired_token_and_a_missing_pool_are_no_errors():
    keystone = "https://engine.test:35357/v2.0"
    pool = "https://engine.test:9876/v2/lbaas/pools/p"
    token = {"access": {"token": {"id": "t"}, "serviceCatalog": [
        {"type": "load-balancer", "endpoints": [{"publicURL": "https://engine.test:9876/"}]}]}}

    async def scenario():
        client = ProviderClient(keystone, "u", "p", None)
        with aioresponses() as mock:
            mock.post(f"{keystone}/tokens", payload=token, repeat=True)
            mock.get(pool, status=401)
            mock.get(pool, payload={"pool": {"id": "p"}})
            mock.get(pool, status=404)
            mock.get(pool, status=500)
            mock.get(pool, exception=asyncio.TimeoutError())
            assert (await client.get_pool("p"))["id"] == "p"
            for _ in range(3):
                with pytest.raises(ProviderError):
                    await client.get_pool("p")
        await client.close()

    asyncio.run(scenario())
    assert telemetry.REQUEST_ERRORS.value(service="provider", reason="500") == 1
    assert telemetry.REQUEST_ERRORS.value(service="provider", reason="timeout") == 1
    assert telemetry.REQUEST_ERRORS.value(service="provider", reason="401") == 0
    assert telemetry.REQUEST_ERRORS.value(service="provider", reason="404") == 0


def test_every_attempt_to_ask_prometheus_counts():
    async def scenario():
        client = PrometheusClient(url="http://prometheus.test", attempts=2)
        with aioresponses() as mock:
            url = re.compile(r"^http://prometheus\.test/api/v1/query.*$")
            mock.get(url, status=503)
            mock.get(url, payload={"status": "success", "data": {"result": []}})
            assert await client.query("up") == []
            mock.get(url, status=400, payload={"status": "error", "error": "bad query"})
            with pytest.raises(ValueError, match="bad query"):
                await client.query("up")
        await client.close()

    asyncio.run(scenario())
    assert telemetry.REQUEST_DURATION.count(service="prometheus") == 3
    assert telemetry.REQUEST_ERRORS.value(service="prometheus", reason="503") == 1


def test_notifications_by_result():
    async def scenario():
        dispatcher = Dispatcher(retries=1, backoff=(0,))
        answers = [None, DeliveryError("HTTP 500"), None, DeliveryError("HTTP 500"), DeliveryError("HTTP 500")]

        async def deliver(target, message, group=None):
            answer = answers.pop(0)
            if answer is not None:
                raise answer

        dispatcher.deliver = deliver
        target = Target(id=str(uuid.uuid4()), name="hooks", type="webhook")
        for _ in range(3):
            dispatcher.send(target, {"Event": "x"})
            await dispatcher.drain()

    asyncio.run(scenario())
    counts = {result: telemetry.NOTIFICATIONS.value(target="hooks", type="webhook", result=result)
              for result in telemetry.NOTIFICATION_RESULTS}
    assert counts == {"delivered": 2, "retried": 2, "failed": 1}


# ---------------------------------------------------------------------------
# The groups
# ---------------------------------------------------------------------------

@requires_db
def test_the_gauges_of_a_group():
    async def scenario():
        async with get_db() as db:
            # the profile holds 4 VMs of 2 vCPUs
            group = await make_group(db, min_size=1, max_size=10, desired=3, cpu_max=8)
            cpu = await make_rule(db, group, "cpu", ">", 70)
            ram = await make_rule(db, group, "ram", ">", 80)
            await make_instance(db, group)
            sick = await make_instance(db, group)
            assert await lb_crud.mark_unhealthy(db, sick.instance_id, "no answer")
            await make_instance(db, group, provisioned=False, created_ago=10)  # minutes
            await make_instance(db, group, status="standby", lifecycle_state=lifecycle.STANDBY)
        controller = make_controller(metrics=FakeMetrics({"cpu": 50.0, "ram": None}))
        async with get_db() as db:
            fresh = await crud.get_autoscaling_group(db, group.id)
            state = await controller._state(db, fresh)
            controller._record_stats(fresh, state, 4)
            await controller._evaluate_rules(db, fresh, state, 4, 4)
        await settle(controller)

        metrics = parse(controller.render_metrics())
        name = {"group": "runners"}
        assert value(metrics, "build_info", version=__version__) == 1
        sizes = [value(metrics, m, **name) for m in ("group_desired_capacity", "group_min_size", "group_max_size",
                                                     "group_capacity_limit")]
        assert sizes == [3, 1, 10, 4]
        states = {s: value(metrics, "group_instances", state=s, **name)
                  for s in ("serving", "provisioned", "pending", "draining", "failed", "unhealthy", "standby",
                            "replacing")}
        assert states == {"serving": 3, "provisioned": 2, "pending": 1, "draining": 0, "failed": 0, "unhealthy": 1,
                          "standby": 1, "replacing": 0}
        assert 595 <= value(metrics, "group_oldest_launch_age_seconds", **name) <= 660
        assert value(metrics, "group_last_evaluation_timestamp_seconds", **name) == pytest.approx(
            datetime.now(timezone.utc).timestamp(), abs=60)

        on_cpu = {"policy": cpu.id, "metric": "cpu", "operator": ">", **name}
        on_ram = {"policy": ram.id, "metric": "ram", "operator": ">", **name}
        assert value(metrics, "policy_value", **on_cpu) == 50 and value(metrics, "policy_threshold", **on_cpu) == 70
        assert value(metrics, "policy_triggered", **on_cpu) == 0 and value(metrics, "policy_has_data", **on_cpu) == 1
        # no data is not 0 %
        assert value(metrics, "policy_value", **on_ram) is None
        assert value(metrics, "policy_has_data", **on_ram) == 0

        # the counters are there before anything happened: their first increase is seen
        assert value(metrics, "failures_total", operation="launch", **name) == 0
        assert value(metrics, "refreshes_total", status="Failed", **name) == 0

        # another controller takes over: this one no longer reports the group
        await controller._step_down()
        assert not any('group="runners"' in label for key in parse(controller.render_metrics()) for label in key[1:]
                       if key[0].startswith(("group_", "policy_")))

    run_with_db(scenario)


@requires_db
def test_launches_failures_and_deletions_of_a_group():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=2, scaling_mode="manual")
        controller = make_controller()
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        name = {"group": "runners"}
        assert telemetry.ACTIONS.value(action="instance_created", **name) == 2
        assert telemetry.LAUNCH_DURATION.count(**name) == 2

        # the engine refuses the next VM, and the deletion of an old one
        async def refuse(*args, **kwargs):
            raise engine_error("Unknown Data Center status", 409)

        async def stay(ovirt_id, ctx, own=None, detached=None):
            return False

        controller.ovirt.create_vm, controller.ovirt.destroy_vm = refuse, stay
        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 3})
            instance = (await crud.get_instances_by_group(db, group.id))[0]
        await controller.evaluate_and_scale(str(group.id))
        controller.is_leader = True
        controller.terminate_instance(str(instance.instance_id))
        await settle(controller)
        assert telemetry.FAILURES.value(operation="create", **name) == 1
        assert telemetry.FAILURES.value(operation="delete", **name) == 1
        assert telemetry.ACTIONS.value(action="instance_deleted", **name) == 0

        # the evaluation itself fails
        async def fail(*args, **kwargs):
            raise RuntimeError("boom")

        controller._group_networks = fail
        await controller.evaluate_and_scale(str(group.id))
        assert telemetry.FAILURES.value(operation="evaluate", **name) == 1

        # a VM that does not get in service
        await controller._mark_failed(str(instance.instance_id), "ctx", "no IP", GroupInfo.of(group), "web-1")
        assert telemetry.FAILURES.value(operation="launch", **name) == 1

        # a group being deleted is not evaluated any more: no alert about that
        async with get_db() as db:
            await crud.mark_autoscaling_group_for_deletion(db, group.id)
        controller.delete_group = never
        await controller._schedule_groups()
        await settle(controller)
        metrics = parse(controller.render_metrics())
        assert value(metrics, "group_desired_capacity", **name) is None
        assert value(metrics, "failures_total", operation="delete", **name) == 1

    async def never(group_id):
        pass

    run_with_db(scenario)


@requires_db
def test_a_vm_gone_after_its_launching_hooks_is_a_failed_launch():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
            inst = await make_instance(db, group, provisioned=False)
        controller = make_controller()
        sent = []

        async def gone(*args, **kwargs):
            raise VmNotFound(str(inst.instance_id))

        async def notify(group_id, group_name, event, *args):
            sent.append((group_name, event))

        controller._enter_service, controller._notify_group = gone, notify
        controller._spawn_enter_service(group, str(inst.instance_id), "web-1")
        await settle(controller)
        assert sent == [("runners", lifecycle.LAUNCH_ERROR)]
        assert telemetry.FAILURES.value(group="runners", operation="launch") == 1

    run_with_db(scenario)


@requires_db
def test_leaving_standby_is_no_launch():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
            inst = await make_instance(db, group, lifecycle_state=lifecycle.PENDING)
            # in service before: its age says nothing about a launch
            controller = make_controller()
            state = await controller._state(db, group)
            controller._record_stats(group, state, 10)
        assert controller.group_stats[str(group.id)]["oldest_launch"] is None
        assert value(parse(controller.render_metrics()), "group_oldest_launch_age_seconds", group="runners") == 0
        assert inst.provisioned

    run_with_db(scenario)


@requires_db
def test_an_instance_refresh_shows_its_progress_and_its_end():
    async def scenario():
        async with get_db() as db:
            group = await make_group(db, desired=1, scaling_mode="manual")
            old = await make_instance(db, group)
            preferences = {"min_healthy_percentage": 100, "max_healthy_percentage": 200, "instance_warmup": 0,
                           "skip_matching": False, "checkpoint_percentages": None, "checkpoint_delay": 3600,
                           "auto_rollback": False, "scale_in_protected_instances": "Refresh"}
            await refresh_crud.start_refresh(db, group.id, None, preferences)
        controller = make_controller()
        controller.ovirt.add_vm(old.instance_id, "web-old")
        await controller.evaluate_and_scale(str(group.id))
        metrics = parse(controller.render_metrics())
        assert value(metrics, "group_refresh_progress_percent", group="runners", status="InProgress") == 0
        for _ in range(6):
            await settle(controller)
            await controller.evaluate_and_scale(str(group.id))
        metrics = parse(controller.render_metrics())
        assert value(metrics, "refreshes_total", group="runners", status="Successful") == 1
        assert not any(key[0] == "group_refresh_progress_percent" for key in metrics)

    run_with_db(scenario)


# ---------------------------------------------------------------------------
# The documentation and the alert rules name what exists
# ---------------------------------------------------------------------------

def exposed_names() -> set[str]:
    text = make_controller().render_metrics()
    names = {line.split()[2] for line in text.splitlines() if line.startswith("# TYPE")}
    histograms = {line.split()[2] for line in text.splitlines()
                  if line.startswith("# TYPE") and line.endswith("histogram")}
    return names | {f"{name}_{suffix}" for name in histograms for suffix in ("bucket", "sum", "count")}


def test_every_metric_is_documented_and_nothing_else():
    text = (DOCS / "monitoring.md").read_text(encoding="utf-8")
    table = set(re.findall(r"^\| `([a-z_]+)` \| (?:gauge|counter|histogram) \|", text, re.MULTILINE))
    names = {name.removeprefix(telemetry.PREFIX) for name in exposed_names()}
    base = {n for n in names if not (n.endswith(("_bucket", "_sum", "_count")))}
    assert table == base


def test_the_alert_rules_use_metrics_that_exist():
    yaml = pytest.importorskip("yaml")
    rules = yaml.safe_load((DOCS / "monitoring" / "alerts.yml").read_text(encoding="utf-8"))
    alerts = [rule for group in rules["groups"] for rule in group["rules"]]
    names = exposed_names()
    for alert in alerts:
        used = set(re.findall(r"ovirt_autoscaler_[a-z_]+", alert["expr"]))
        assert used and used <= names, alert["alert"]
        assert alert["labels"]["severity"] in ("critical", "warning", "info")
        assert alert["annotations"]["summary"] and alert["annotations"]["description"]
    text = (DOCS / "monitoring.md").read_text(encoding="utf-8")
    assert {a["alert"] for a in alerts} == set(re.findall(r"^\| `(OvirtAutoscaler\w+)`", text, re.MULTILINE))


def test_the_age_of_a_launch_grows_between_evaluations():
    controller = make_controller()
    now = datetime.now(timezone.utc)
    controller.clock = lambda: now
    controller.group_stats["g"] = {
        "name": "web", "desired": 1, "min": 0, "max": 1, "limit": 1, "instances": {}, "suspended": {}, "updated_at": 1.0,
        "oldest_launch": now - timedelta(seconds=100)}
    assert value(parse(controller.render_metrics()), "group_oldest_launch_age_seconds", group="web") == 100
    now += timedelta(seconds=50)
    assert value(parse(controller.render_metrics()), "group_oldest_launch_age_seconds", group="web") == 150
