"""API v2 against a real database; the token check is replaced (see test_auth.py for it)"""
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx

from ovirt_autoscaling import config
from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from tests.conftest import (
    make_controller,
    make_group,
    make_instance,
    make_launch_template,
    requires_db,
    run_with_db,
    settle,
)

pytestmark = requires_db


def api(scenario, authorized=True):
    async def wrapped():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test/v2") as client:
            await scenario(client)

    if authorized:
        main.app.dependency_overrides[main.authenticated] = lambda: None
        main.app.dependency_overrides[main.instance_or_user] = lambda: None
        main.app.dependency_overrides[main.instance_reader_or_user] = lambda: None
    try:
        run_with_db(wrapped)
    finally:
        main.app.dependency_overrides.clear()


async def make_profile(client, cpu_max=60, ram_max=110):
    resp = await client.post("/cluster-profiles", json={"cpu_max": cpu_max, "ram_max": ram_max})
    assert resp.status_code == 201
    return resp.json()


async def make_instance_of(group, **kwargs):
    async with get_db() as db:
        return await make_instance(db, group, **kwargs)


async def make_launch(**data) -> str:
    """Id of a new launch template (made in the DB: the API would check it against the engine)"""
    async with get_db() as db:
        return str((await make_launch_template(db, **data)).id)


def group_payload(profile_id, launch_template_id, **overrides):
    payload = {
        "name": "runners",
        "launch_template_id": launch_template_id,
        "cluster_configuration_profile_id": profile_id,
        "min_size": 1,
        "max_size": 5,
        "desired_capacity": 1,
        "naming_template": "web",
        "tags": {"team": "ci"},
        "soft_scale_down_enabled": True,
    }
    payload.update(overrides)
    return payload


def policy_payload(**overrides):
    payload = {
        "metric_name": "cpu",
        "comparison_operator": ">",
        "adjustment_value": 2,
        "evaluation_period": 3,
        "threshold": 70,
    }
    payload.update(overrides)
    return payload


def test_group_and_policy_validation():
    async def scenario(client):
        profile = await make_profile(client)
        assert (await client.post("/cluster-profiles", json={"cpu_max": 0, "ram_max": 110})).status_code == 422

        launch = await make_launch()
        assert (await client.post("/groups", json=group_payload(profile["id"], launch, min_size=6))).status_code == 422
        resp = await client.post("/groups", json=group_payload(str(uuid.uuid4()), launch))
        assert resp.status_code == 422 and "does not exist" in resp.json()["detail"]
        resp = await client.post("/groups", json=group_payload(profile["id"], launch))
        assert resp.status_code == 201
        group = resp.json()
        assert group["marked_for_deletion"] is False and group["scaling_mode"] == "metrics"
        assert [g["id"] for g in (await client.get("/groups")).json()] == [group["id"]]

        # partial update is validated against the stored values
        resp = await client.patch(f"/groups/{group['id']}", json={"min_size": 7})
        assert resp.status_code == 422
        resp = await client.patch(f"/groups/{group['id']}", json={"max_size": 7, "min_size": 2})
        assert resp.status_code == 200 and resp.json()["max_size"] == 7
        resp = await client.patch(f"/groups/{group['id']}", json={"cluster_configuration_profile_id": str(uuid.uuid4())})
        assert resp.status_code == 422

        policies = f"/groups/{group['id']}/policies"
        assert (await client.post(policies, json=policy_payload(metric_name="disk"))).status_code == 422
        assert (await client.post(policies, json=policy_payload(comparison_operator="=>"))).status_code == 422
        assert (await client.post(policies, json=policy_payload(evaluation_period=0))).status_code == 422
        assert (await client.post(f"/groups/{uuid.uuid4()}/policies", json=policy_payload())).status_code == 404
        resp = await client.post(policies, json=policy_payload())
        assert resp.status_code == 201
        policy = resp.json()
        assert policy["autoscaling_group_id"] == group["id"] and "adjustment_type" not in policy

        assert [p["metric_name"] for p in (await client.get(policies)).json()] == ["cpu"]
        resp = await client.patch(f"/policies/{policy['id']}", json={"threshold": 80})
        assert resp.status_code == 200 and resp.json()["threshold"] == 80
        assert (await client.get(f"/policies/{policy['id']}")).json()["threshold"] == 80
        assert (await client.delete(f"/policies/{policy['id']}")).status_code == 204
        assert (await client.get(f"/policies/{policy['id']}")).status_code == 404
        assert (await client.delete(f"/policies/{policy['id']}")).status_code == 404

    api(scenario)


def test_invalid_ids_are_rejected_not_500():
    async def scenario(client):
        assert (await client.get("/groups/not-a-uuid")).status_code == 422
        assert (await client.get(f"/groups/{uuid.uuid4()}")).status_code == 404
        assert (await client.delete("/instances/123")).status_code == 422

    api(scenario)


def test_delete_group_marks_it():
    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db)
        resp = await client.delete(f"/groups/{group.id}")
        assert resp.status_code == 202 and resp.json()["marked_for_deletion"] is True

    api(scenario)


def test_instances_of_a_group():
    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db, name="a")
            other = await make_group(db, name="b")
            mine = await make_instance(db, group)
            await make_instance(db, other)

        listed = (await client.get(f"/groups/{group.id}/instances")).json()
        assert [i["instance_id"] for i in listed] == [str(mine.instance_id)]
        listed = (await client.get("/instances", params={"autoscaling_group_id": str(group.id)})).json()
        assert [i["instance_id"] for i in listed] == [str(mine.instance_id)]
        assert len((await client.get("/instances")).json()) == 2
        assert (await client.get(f"/groups/{uuid.uuid4()}/instances")).status_code == 404

    api(scenario)


def test_scale_down_chosen_instance(monkeypatch):
    """drain + decrement: the group shrinks by exactly this VM, deleted by the controller once drained"""
    controller = make_controller()
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db, desired=3, min_size=1)
            instances = [await make_instance(db, group) for _ in range(3)]
        chosen = instances[1]
        params = {"decrement_desired_capacity": "true"}

        resp = await client.delete(f"/instances/{chosen.instance_id}", params=params)
        assert resp.status_code == 202
        assert resp.json()["status"] == "terminating" and resp.json()["termination_requested"] == "drain"
        assert controller._deleting == set()

        # a repeated request does not shrink the group twice
        assert (await client.delete(f"/instances/{chosen.instance_id}", params=params)).status_code == 202
        assert (await client.get(f"/groups/{group.id}")).json()["desired_capacity"] == 2

        listed = {i["instance_id"]: i for i in (await client.get("/instances")).json()}
        assert listed[str(chosen.instance_id)]["termination_requested"] == "drain"
        assert listed[str(instances[0].instance_id)]["termination_requested"] is None
        assert listed[str(instances[0].instance_id)]["provisioned_at"] is not None

    api(scenario)


def test_delete_instance_conflict_and_not_found(monkeypatch):
    monkeypatch.setattr(main, "controller", make_controller())

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db, desired=1, min_size=1)
            inst = await make_instance(db, group)

        resp = await client.delete(f"/instances/{inst.instance_id}", params={"decrement_desired_capacity": "true"})
        assert resp.status_code == 409 and "min_size" in resp.json()["detail"]
        assert (await client.get(f"/instances/{inst.instance_id}")).json()["status"] == "up"  # nothing changed
        assert (await client.delete(f"/instances/{uuid.uuid4()}")).status_code == 404

    api(scenario)


def test_immediate_delete_on_active_controller(monkeypatch):
    controller = make_controller()
    controller.is_leader = True
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db, desired=2)
            inst = await make_instance(db, group)

        resp = await client.delete(f"/instances/{inst.instance_id}", params={"force": "true"})
        assert resp.status_code == 202 and resp.json()["termination_requested"] == "immediate"
        assert resp.json()["lifecycle_state"] == "Terminating:Proceed"
        await settle(controller)

        assert controller.ovirt.destroyed == [str(inst.instance_id)]
        assert (await client.get(f"/instances/{inst.instance_id}")).status_code == 404
        # without decrement_desired_capacity the group gets a replacement
        assert (await client.get(f"/groups/{group.id}")).json()["desired_capacity"] == 2

    api(scenario)


def test_delete_on_standby_is_stored_for_the_active_controller(monkeypatch):
    controller = make_controller()
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db)
            inst = await make_instance(db, group)

        resp = await client.delete(f"/instances/{inst.instance_id}", params={"force": "true"})
        assert resp.status_code == 202 and resp.json()["termination_requested"] == "immediate"
        assert controller._deleting == set()
        assert controller.ovirt.destroyed == []

        # gracefully: the termination notice of the group
        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"termination_notice_seconds": 120})
        other = await make_instance_of(group)
        resp = await client.delete(f"/instances/{other.instance_id}")
        body = resp.json()
        assert resp.status_code == 202 and body["termination_requested"] == "drain"
        assert body["lifecycle_state"] == "InService:TerminationNotice" and body["termination_time"]

    api(scenario)


def test_scaling_mode_of_a_group():
    async def scenario(client):
        profile = await make_profile(client)
        launch = await make_launch()
        group = (await client.post("/groups", json=group_payload(profile["id"], launch))).json()
        assert group["scaling_mode"] == "metrics"

        bad = group_payload(profile["id"], launch, scaling_mode="schedule")
        assert (await client.post("/groups", json=bad)).status_code == 422
        resp = await client.patch(f"/groups/{group['id']}", json={"scaling_mode": "manual"})
        assert resp.status_code == 200 and resp.json()["scaling_mode"] == "manual"

    api(scenario)


def test_set_desired_capacity():
    async def scenario(client):
        profile = await make_profile(client)
        group = (await client.post("/groups", json=group_payload(profile["id"], await make_launch(), max_size=5))).json()
        url = f"/groups/{group['id']}/set-desired-capacity"

        resp = await client.post(url, json={"desired_capacity": 4})
        assert resp.status_code == 200 and resp.json()["desired_capacity"] == 4

        resp = await client.post(url, json={"desired_capacity": 6})
        assert resp.status_code == 422 and "max_size 5" in resp.json()["detail"]
        assert (await client.post(url, json={"desired_capacity": 0})).status_code == 422  # min_size 1
        assert (await client.post(url, json={"desired_capacity": -1})).status_code == 422
        missing = f"/groups/{uuid.uuid4()}/set-desired-capacity"
        assert (await client.post(missing, json={"desired_capacity": 1})).status_code == 404

        # a scale-down by the policies started the cooldown: honored on request only, and only downwards
        async with get_db() as db:
            await crud.create_or_update_autoscaling_timer(
                db, group["id"], {"not_before_down": datetime.now(timezone.utc) + timedelta(minutes=5)}
            )
        resp = await client.post(url, json={"desired_capacity": 2, "honor_cooldown": True})
        assert resp.status_code == 409 and "cooldown" in resp.json()["detail"]
        resp = await client.post(url, json={"desired_capacity": 5, "honor_cooldown": True})
        assert resp.status_code == 200
        resp = await client.post(url, json={"desired_capacity": 2})
        assert resp.status_code == 200 and resp.json()["desired_capacity"] == 2

        assert (await client.delete(f"/groups/{group['id']}")).status_code == 202
        resp = await client.post(url, json={"desired_capacity": 3})
        assert resp.status_code == 409 and "being deleted" in resp.json()["detail"]

    api(scenario)


def test_group_names_are_unique():
    async def scenario(client):
        profile = await make_profile(client)
        launch = await make_launch()
        runners = (await client.post("/groups", json=group_payload(profile["id"], launch))).json()
        web = (await client.post("/groups", json=group_payload(profile["id"], launch, name="web"))).json()

        resp = await client.post("/groups", json=group_payload(profile["id"], launch))
        assert resp.status_code == 409
        assert resp.json()["detail"] == "An autoscaling group named runners exists"
        assert [g["name"] for g in (await client.get("/groups")).json()] == ["runners", "web"]

        # a taken name changes nothing, not even the other fields of the request
        resp = await client.patch(f"/groups/{web['id']}", json={"name": "runners", "max_size": 4})
        assert resp.status_code == 409 and "named runners exists" in resp.json()["detail"]
        assert (await client.get(f"/groups/{web['id']}")).json()["max_size"] == 5
        # its own name, and a free one
        assert (await client.patch(f"/groups/{web['id']}", json={"name": "web", "max_size": 4})).status_code == 200
        resp = await client.patch(f"/groups/{web['id']}", json={"name": "frontend"})
        assert resp.status_code == 200 and resp.json()["name"] == "frontend"

        # the name of a group being deleted is free once the group is gone
        assert (await client.delete(f"/groups/{runners['id']}")).status_code == 202
        resp = await client.post("/groups", json=group_payload(profile["id"], launch))
        assert resp.status_code == 409 and resp.json()["detail"] == "An autoscaling group named runners exists (being deleted)"
        resp = await client.patch(f"/groups/{web['id']}", json={"name": "runners"})
        assert resp.status_code == 409 and "(being deleted)" in resp.json()["detail"]
        async with get_db() as db:
            await crud.finalize_autoscaling_group_deletion(db, uuid.UUID(runners["id"]))
        assert (await client.post("/groups", json=group_payload(profile["id"], launch))).status_code == 201

        assert (await client.post("/groups", json=group_payload(profile["id"], launch, name="x" * 256))).status_code == 422

    api(scenario)


def test_group_name_race_ends_in_409():
    """Both requests pass the check before writing: the constraint of the database decides"""
    async def scenario(client):
        profile = await make_profile(client)
        launch = await make_launch()
        check = crud._check_group_name_free

        async def no_check(db, name, own_id=None):
            return None

        crud._check_group_name_free = no_check
        try:
            first = await client.post("/groups", json=group_payload(profile["id"], launch, name="batch"))
            second = await client.post("/groups", json=group_payload(profile["id"], launch, name="batch"))
            web = (await client.post("/groups", json=group_payload(profile["id"], launch, name="web"))).json()
            renamed = await client.patch(f"/groups/{web['id']}", json={"name": "batch"})
        finally:
            crud._check_group_name_free = check
        assert first.status_code == 201
        assert second.status_code == 409 and second.json()["detail"] == "An autoscaling group named batch exists"
        assert renamed.status_code == 409 and (await client.get(f"/groups/{web['id']}")).json()["name"] == "web"

    api(scenario)


def test_dwh_source_needs_policies_of_two_minutes_at_least(monkeypatch):
    monkeypatch.setattr(main.controller.metrics, "source", SimpleNamespace(name="dwh", min_evaluation_period=2))

    async def scenario(client):
        profile = await make_profile(client)
        group = (await client.post("/groups", json=group_payload(profile["id"], await make_launch()))).json()
        policies = f"/groups/{group['id']}/policies"

        resp = await client.post(policies, json=policy_payload(evaluation_period=1))
        assert resp.status_code == 422 and "at least 2 minutes" in resp.json()["detail"]
        # the service no longer reads Kubernetes requests
        resp = await client.post(policies, json=policy_payload(metric_name="cpu_requests", evaluation_period=2))
        assert resp.status_code == 422

        policy = (await client.post(policies, json=policy_payload(evaluation_period=2))).json()
        assert (await client.patch(f"/policies/{policy['id']}", json={"evaluation_period": 1})).status_code == 422
        assert (await client.patch(f"/policies/{policy['id']}", json={"threshold": 80})).status_code == 200
        assert (await client.patch(f"/policies/{uuid.uuid4()}", json={"threshold": 80})).status_code == 404

        info = (await client.get("/info")).json()
        assert info["metrics_source"] == "dwh" and info["min_evaluation_period"] == 2

    api(scenario)


def test_health_metrics_and_info():
    async def scenario(client):
        resp = await client.get("http://test/healthz")
        assert resp.status_code == 503  # controller is not started in tests
        assert resp.json()["leader"] is False
        metrics = (await client.get("http://test/metrics")).text
        assert "ovirt_autoscaler_up 0" in metrics

        info = (await client.get("/info")).json()
        assert info["metrics_source"] == "prometheus" and info["auth_plugin"] == "role"
        assert info["engine_user"] == config.OVIRT_USERNAME
        assert info["controller"] == {"healthy": False, "leader": False}

    api(scenario)


def test_the_metrics_need_their_token_once_it_is_set(monkeypatch):
    monkeypatch.setattr(config, "API_METRICS_TOKEN", "s3cret")

    async def scenario(client):
        url = "http://test/metrics"
        for headers in ({}, {"Authorization": "Bearer wrong"}, {"Authorization": "Basic s3cret"}):
            resp = await client.get(url, headers=headers)
            assert resp.status_code == 401 and resp.headers["www-authenticate"] == "Bearer"
        resp = await client.get(url, headers={"Authorization": "Bearer s3cret"})
        assert resp.status_code == 200 and "ovirt_autoscaler_build_info" in resp.text
        assert (await client.get("http://test/healthz")).status_code == 503  # still open
        # it is the token of the metrics only
        assert (await client.get("/groups", headers={"Authorization": "Bearer s3cret"})).status_code != 200

    api(scenario, authorized=False)


def test_profile_in_use_cannot_be_deleted():
    async def scenario(client):
        profile = await make_profile(client)
        group = (await client.post("/groups", json=group_payload(profile["id"], await make_launch()))).json()

        resp = await client.delete(f"/cluster-profiles/{profile['id']}")
        assert resp.status_code == 409 and "runners" in resp.json()["detail"]

        assert (await client.delete(f"/groups/{group['id']}")).status_code == 202
        resp = await client.delete(f"/cluster-profiles/{profile['id']}")
        assert resp.status_code == 409 and "being deleted" in resp.json()["detail"]

        async with get_db() as db:
            await crud.finalize_autoscaling_group_deletion(db, group["id"])
        assert (await client.delete(f"/cluster-profiles/{profile['id']}")).status_code == 204
        assert (await client.delete(f"/cluster-profiles/{profile['id']}")).status_code == 404

    api(scenario)


def test_without_a_token_only_health_metrics_and_tokens_are_open():
    async def scenario(client):
        for method, path in [("GET", "/groups"), ("POST", "/groups"), ("GET", "/info"),
                             ("GET", "/instances"), ("DELETE", f"/instances/{uuid.uuid4()}"),
                             ("GET", "/cluster-profiles"), ("PATCH", f"/policies/{uuid.uuid4()}")]:
            resp = await client.request(method, path)
            assert resp.status_code == 401, (method, path)
            assert resp.headers["www-authenticate"] == "Bearer"
        assert (await client.get("http://test/metrics")).status_code == 200
        assert (await client.get("http://test/healthz")).status_code == 503
        assert (await client.post("/tokens", json={})).status_code == 422  # reached, not refused
        # the 1.x paths are gone
        assert (await client.get("http://test/autoscaling_groups")).status_code == 404

    api(scenario, authorized=False)
