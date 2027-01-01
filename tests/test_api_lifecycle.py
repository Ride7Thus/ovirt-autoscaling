"""API v2 of stage 8: lifecycle hooks and actions, notification targets, group notifications,
activities, detach and scale-in protection"""
import uuid
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import delete

from ovirt_autoscaling import lifecycle
from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import AutoScalingGroup
from tests.conftest import FakeClock, make_controller, make_group, make_instance, requires_db, run_with_db, settle

pytestmark = requires_db


def api(scenario, monkeypatch, controller=None):
    controller = controller or make_controller(clock=FakeClock())
    monkeypatch.setattr(main, "controller", controller)

    async def wrapped():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test/v2") as client:
            await scenario(client, controller)

    main.app.dependency_overrides[main.authenticated] = lambda: None
    main.app.dependency_overrides[main.instance_or_user] = lambda: None
    main.app.dependency_overrides[main.instance_reader_or_user] = lambda: None
    try:
        run_with_db(wrapped)
    finally:
        main.app.dependency_overrides.clear()


async def group_with(desired=2, n=2, **kwargs):
    async with get_db() as db:
        group = await make_group(db, desired=desired, **kwargs)
        instances = [await make_instance(db, group) for _ in range(n)]
    return group, instances


WEBHOOK = {"name": "hooks", "type": "webhook", "url": "https://hooks.test/in", "secret": "s3cret"}


def test_notification_targets_keep_their_secret_to_themselves(monkeypatch):
    async def scenario(client, controller):
        resp = await client.post("/notification-targets", json=WEBHOOK)
        assert resp.status_code == 201
        target = resp.json()
        assert target["secret_set"] is True and "secret" not in target and target["used_by"] == []
        assert (await client.post("/notification-targets", json=WEBHOOK)).status_code == 409

        # what a type needs
        bad = [
            {"name": "a", "type": "webhook", "url": "ftp://x"},
            {"name": "b", "type": "sns", "topic_arn": "arn:aws:sns:us-east-1:0:t"},
            {"name": "c", "type": "sqs", "url": "https://sqs.test/q"},
            {"name": "d", "type": "amqp", "url": "amqp://guest:guest@rabbit/"},
            {"name": "e", "type": "smtp", "url": "smtp://x"},
        ]
        for body in bad:
            assert (await client.post("/notification-targets", json=body)).status_code == 422, body

        path = f"/notification-targets/{target['id']}"
        resp = await client.patch(path, json={"url": "https://hooks.test/v2"})
        assert resp.json()["url"] == "https://hooks.test/v2" and resp.json()["secret_set"] is True
        resp = await client.patch(path, json={"secret": ""})
        assert resp.json()["secret_set"] is False

        controller.dispatcher.fail.add("hooks")
        assert (await client.post(f"{path}/test")).json() == {"delivered": False, "error": "HTTP 500"}
        controller.dispatcher.fail.clear()
        assert (await client.post(f"{path}/test")).json() == {"delivered": True, "error": None}
        assert controller.dispatcher.events() == [lifecycle.TEST_NOTIFICATION]
        assert (await client.post(f"/notification-targets/{uuid.uuid4()}/test")).status_code == 404

    api(scenario, monkeypatch)


def test_lifecycle_hooks_and_the_targets_they_use(monkeypatch):
    async def scenario(client, controller):
        group, _ = await group_with()
        target = (await client.post("/notification-targets", json=WEBHOOK)).json()
        hook = {"name": "drain-app", "transition": lifecycle.TERMINATING_TRANSITION,
                "notification_target_id": target["id"], "heartbeat_timeout": 600}
        resp = await client.post(f"/groups/{group.id}/lifecycle-hooks", json=hook)
        assert resp.status_code == 201
        created = resp.json()
        assert (created["default_result"], created["heartbeat_timeout"]) == ("ABANDON", 600)
        await settle(controller)
        [(name, test)] = controller.dispatcher.sent
        assert (name, test["Event"], test["LifecycleHookName"]) == ("hooks", lifecycle.TEST_NOTIFICATION, "drain-app")

        assert (await client.post(f"/groups/{group.id}/lifecycle-hooks", json=hook)).status_code == 409
        assert (await client.post(f"/groups/{group.id}/lifecycle-hooks",
                                  json={**hook, "name": "x", "heartbeat_timeout": 10})).status_code == 422
        assert (await client.post(f"/groups/{group.id}/lifecycle-hooks",
                                  json={**hook, "name": "y", "notification_target_id": str(uuid.uuid4())})
                ).status_code == 422

        resp = await client.patch(f"/lifecycle-hooks/{created['id']}",
                                  json={"default_result": "CONTINUE", "notification_target_id": None})
        assert (resp.json()["default_result"], resp.json()["notification_target_id"]) == ("CONTINUE", None)
        await client.patch(f"/lifecycle-hooks/{created['id']}", json={"notification_target_id": target["id"]})

        # a target in use stays
        resp = await client.delete(f"/notification-targets/{target['id']}")
        assert resp.status_code == 409 and "lifecycle hook runners/drain-app" in resp.json()["detail"]
        assert (await client.get(f"/notification-targets/{target['id']}")).json()["used_by"] == [
            "lifecycle hook runners/drain-app"]

        assert [h["name"] for h in (await client.get(f"/groups/{group.id}/lifecycle-hooks")).json()] == ["drain-app"]
        assert (await client.delete(f"/lifecycle-hooks/{created['id']}")).status_code == 204
        assert (await client.get(f"/lifecycle-hooks/{created['id']}")).status_code == 404
        assert (await client.delete(f"/notification-targets/{target['id']}")).status_code == 204

    api(scenario, monkeypatch)


def test_lifecycle_actions_are_completed_with_their_token_without_sso(monkeypatch):
    async def scenario(client, controller):
        group, [inst, _] = await group_with()
        async with get_db() as db:
            hook = await lc.create_hook(db, group.id, {"name": "a", "transition": lifecycle.TERMINATING_TRANSITION,
                                                        "heartbeat_timeout": 60})
            [action] = await lc.start_actions(db, inst, [hook], lifecycle.TERMINATING_TRANSITION, controller.clock(),
                                              lifecycle.TERMINATING_WAIT, [lifecycle.IN_SERVICE])
        main.app.dependency_overrides.clear()  # no SSO token from here on
        assert (await client.get("/groups")).status_code == 401

        url = f"/lifecycle-actions/{action.token}"
        controller.clock.advance(30)
        resp = await client.post(f"{url}/heartbeat")
        assert resp.status_code == 200 and resp.json()["result"] is None
        assert "token" not in resp.json()
        assert (await client.post(f"{url}/complete", json={"result": "MAYBE"})).status_code == 422
        resp = await client.post(f"{url}/complete", json={"result": "CONTINUE"})
        assert resp.status_code == 200 and (resp.json()["result"], resp.json()["completed_by"]) == ("CONTINUE", "api")
        assert (await client.post(f"{url}/complete", json={"result": "CONTINUE"})).status_code == 409
        assert (await client.post(f"{url}/heartbeat")).status_code == 409
        assert (await client.post("/lifecycle-actions/nope/complete", json={"result": "CONTINUE"})).status_code == 404

    api(scenario, monkeypatch)


def test_complete_lifecycle_action_by_instance(monkeypatch):
    async def scenario(client, controller):
        group, [inst, _] = await group_with()
        async with get_db() as db:
            hooks = [await lc.create_hook(db, group.id, {"name": name, "transition": lifecycle.LAUNCHING})
                     for name in ("a", "b")]
            await lc.start_actions(db, inst, hooks, lifecycle.LAUNCHING, controller.clock(),
                                   lifecycle.PENDING_WAIT, [lifecycle.IN_SERVICE])
        path = f"/instances/{inst.instance_id}/complete-lifecycle-action"
        resp = await client.post(path, json={"result": "CONTINUE"})
        assert resp.status_code == 409 and "name the hook" in resp.json()["detail"]
        assert (await client.post(path, json={"result": "CONTINUE", "lifecycle_hook_name": "a"})).status_code == 200
        assert (await client.post(path, json={"result": "CONTINUE"})).json()["lifecycle_hook_name"] == "b"
        assert (await client.post(path, json={"result": "CONTINUE"})).status_code == 404

        actions = (await client.get(f"/instances/{inst.instance_id}/lifecycle-actions")).json()
        assert [(a["lifecycle_hook_name"], a["result"]) for a in actions] == [("a", "CONTINUE"), ("b", "CONTINUE")]
        assert (await client.get(f"/instances/{uuid.uuid4()}/lifecycle-actions")).status_code == 404

    api(scenario, monkeypatch)


def test_lifecycle_action_heartbeat_by_instance(monkeypatch):
    """A client without the token of the message extends the wait of a long drain"""
    async def scenario(client, controller):
        group, [inst, _] = await group_with()
        async with get_db() as db:
            hooks = [await lc.create_hook(db, group.id, {"name": name, "transition": lifecycle.TERMINATING_TRANSITION,
                                                         "heartbeat_timeout": 60})
                     for name in ("drain", "backup")]
            await lc.start_actions(db, inst, hooks, lifecycle.TERMINATING_TRANSITION, controller.clock(),
                                   lifecycle.TERMINATING_WAIT, [lifecycle.IN_SERVICE])
        path = f"/instances/{inst.instance_id}/record-lifecycle-action-heartbeat"
        started = controller.clock()

        controller.clock.advance(50)
        resp = await client.post(path, json={})
        assert resp.status_code == 409 and "name the hook" in resp.json()["detail"]
        resp = await client.post(path, json={"lifecycle_hook_name": "drain"})
        assert resp.status_code == 200 and resp.json()["result"] is None
        expires = datetime.fromisoformat(resp.json()["expires_at"])
        assert expires == started + timedelta(seconds=110)

        async with get_db() as db:
            await lc.complete_instance_action(db, inst.instance_id, "backup", "CONTINUE", controller.clock())
        assert (await client.post(path, json={})).json()["lifecycle_hook_name"] == "drain"
        assert (await client.post(path, json={"lifecycle_hook_name": "backup"})).status_code == 404
        assert (await client.post(f"/instances/{uuid.uuid4()}/record-lifecycle-action-heartbeat",
                                  json={})).status_code == 404

    api(scenario, monkeypatch)


def test_group_notifications(monkeypatch):
    async def scenario(client, controller):
        group, _ = await group_with()
        target = (await client.post("/notification-targets", json=WEBHOOK)).json()
        path = f"/groups/{group.id}/notifications/{target['id']}"
        events = [lifecycle.TERMINATION_WARNING, lifecycle.LAUNCH, lifecycle.LAUNCH]
        resp = await client.put(path, json={"events": events})
        assert resp.status_code == 200 and resp.json()["events"] == sorted({lifecycle.TERMINATION_WARNING,
                                                                             lifecycle.LAUNCH})
        await settle(controller)
        assert controller.dispatcher.events("hooks") == [lifecycle.TEST_NOTIFICATION]
        assert (await client.put(path, json={"events": ["autoscaling:EC2_INSTANCE_REBOOT"]})).status_code == 422
        assert (await client.put(path, json={"events": []})).status_code == 422
        assert (await client.put(f"/groups/{group.id}/notifications/{uuid.uuid4()}",
                                 json={"events": events})).status_code == 404

        listed = (await client.get(f"/groups/{group.id}/notifications")).json()
        assert [n["notification_target_id"] for n in listed] == [target["id"]]
        assert (await client.delete(path)).status_code == 204
        assert (await client.delete(path)).status_code == 404

    api(scenario, monkeypatch)


def test_detach_keeps_the_vm_and_the_group_replaces_it(monkeypatch):
    async def scenario(client, controller):
        group, [kept, detached] = await group_with(desired=2, min_size=2)
        async with get_db() as db:
            pending = await make_instance(db, group, provisioned=False, status="image_locked")

        resp = await client.post(f"/instances/{detached.instance_id}/detach",
                                 json={"decrement_desired_capacity": True})
        assert resp.status_code == 409 and "min_size" in resp.json()["detail"]
        resp = await client.post(f"/instances/{pending.instance_id}/detach", json={})
        assert resp.status_code == 409 and "Pending" in resp.json()["detail"]

        resp = await client.post(f"/instances/{detached.instance_id}/detach", json={})
        assert resp.status_code == 200 and resp.json()["instance_id"] == str(detached.instance_id)
        assert (await client.get(f"/instances/{detached.instance_id}")).status_code == 404
        assert (await client.get(f"/groups/{group.id}")).json()["desired_capacity"] == 2
        assert controller.ovirt.destroyed == []

        activities = (await client.get(f"/groups/{group.id}/activities")).json()
        assert [(a["activity"], a["status"]) for a in activities] == [("detach", "Successful")]
        assert "replacement" in activities[0]["cause"]
        assert (await client.post(f"/instances/{uuid.uuid4()}/detach", json={})).status_code == 404

    api(scenario, monkeypatch)


def test_activities_of_all_groups(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            groups = [await make_group(db, name=name) for name in ("web", "api", "gone")]
            now = datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc)
            for i, group in enumerate([*groups, *groups]):
                await lc.add_activity(db, group.id, lifecycle.ACTIVITY_LAUNCH, f"Launching {i}",
                                      now + timedelta(minutes=i))

        async def listed(**params):
            resp = await client.get("/activities", params=params)
            assert resp.status_code == 200
            return [a["description"] for a in resp.json()]

        assert await listed() == [f"Launching {i}" for i in (5, 4, 3, 2, 1, 0)]
        assert await listed(limit=2) == ["Launching 5", "Launching 4"]
        newest = (await client.get("/activities", params={"limit": 1})).json()[0]
        assert newest["autoscaling_group_id"] == str(groups[2].id)
        of_one = (await client.get(f"/groups/{groups[0].id}/activities")).json()
        assert [a["description"] for a in of_one] == ["Launching 3", "Launching 0"]

        async with get_db() as db:
            await db.execute(delete(AutoScalingGroup).where(AutoScalingGroup.id == groups[2].id))
            await db.commit()
        assert await listed() == [f"Launching {i}" for i in (4, 3, 1, 0)]
        for limit in (0, 1001):
            assert (await client.get("/activities", params={"limit": limit})).status_code == 422

    api(scenario, monkeypatch)


def test_scale_in_protection_of_an_instance(monkeypatch):
    async def scenario(client, controller):
        group, [inst, _] = await group_with()
        path = f"/instances/{inst.instance_id}/set-protection"
        resp = await client.post(path, json={"protected_from_scale_in": True})
        assert resp.status_code == 200 and resp.json()["protected_from_scale_in"] is True
        assert (await client.get(f"/instances/{inst.instance_id}")).json()["protected_from_scale_in"] is True
        assert (await client.post(f"/instances/{uuid.uuid4()}/set-protection",
                                  json={"protected_from_scale_in": True})).status_code == 404

    api(scenario, monkeypatch)


def test_termination_notice_of_a_group_is_checked(monkeypatch):
    async def scenario(client, controller):
        group, _ = await group_with()
        path = f"/groups/{group.id}"
        assert (await client.patch(path, json={"termination_notice_seconds": 30})).status_code == 422
        assert (await client.patch(path, json={"termination_notice_seconds": 7200})).status_code == 422
        resp = await client.patch(path, json={"termination_notice_seconds": 0,
                                              "new_instances_protected_from_scale_in": True})
        assert resp.status_code == 200
        assert (resp.json()["termination_notice_seconds"], resp.json()["new_instances_protected_from_scale_in"]) == \
            (0, True)
        assert (await client.get(f"/groups/{group.id}/activities", params={"limit": 0})).status_code == 422

    api(scenario, monkeypatch)
