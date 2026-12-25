import uuid

import httpx

import main
from db import crud
from db.database import get_db
from tests.conftest import make_controller, make_group, make_instance, requires_db, run_with_db, settle

pytestmark = requires_db


def api(scenario):
    async def wrapped():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            await scenario(client)
    run_with_db(wrapped)


def group_payload(profile_id, **overrides):
    payload = {
        "name": "runners",
        "template_id": str(uuid.uuid4()),
        "cluster_configuration_profile_id": profile_id,
        "min_size": 1,
        "max_size": 5,
        "desired_capacity": 1,
        "naming_template": "lon2-tvbs-runner",
        "ansible_role": "tvbs-runner",
        "soft_scale_down_enabled": True,
    }
    payload.update(overrides)
    return payload


def rule_payload(group_id, **overrides):
    payload = {
        "autoscaling_group_id": group_id,
        "metric_name": "cpu",
        "comparison_operator": ">",
        "adjustment_type": "absolute",
        "adjustment_value": 2,
        "evaluation_period": 3,
        "threshold": 70,
        "scaling_rule_type": "step",
    }
    payload.update(overrides)
    return payload


def test_group_and_rule_validation():
    async def scenario(client):
        profile = (await client.post("/cluster_profiles", json={"cpu_max": 60, "ram_max": 110})).json()
        assert (await client.post("/cluster_profiles", json={"cpu_max": 0, "ram_max": 110})).status_code == 422

        assert (await client.post("/autoscaling_groups", json=group_payload(profile["id"], min_size=6))).status_code == 422
        resp = await client.post("/autoscaling_groups", json=group_payload(profile["id"]))
        assert resp.status_code == 201
        group = resp.json()
        assert group["marked_for_deletion"] is False

        # partial update is validated against the stored values
        resp = await client.put(f"/autoscaling_groups/{group['id']}", json={"min_size": 7})
        assert resp.status_code == 422
        resp = await client.put(f"/autoscaling_groups/{group['id']}", json={"max_size": 7, "min_size": 2})
        assert resp.status_code == 200 and resp.json()["max_size"] == 7

        assert (await client.post("/scaling_rules", json=rule_payload(group["id"], metric_name="disk"))).status_code == 422
        assert (await client.post("/scaling_rules", json=rule_payload(group["id"], comparison_operator="=>"))).status_code == 422
        assert (await client.post("/scaling_rules", json=rule_payload(group["id"], evaluation_period=0))).status_code == 422
        assert (await client.post("/scaling_rules", json=rule_payload(str(uuid.uuid4())))).status_code == 404
        resp = await client.post("/scaling_rules", json=rule_payload(group["id"]))
        assert resp.status_code == 201

        rules = (await client.get(f"/autoscaling_groups/{group['id']}/scaling_rules")).json()
        assert [r["metric_name"] for r in rules] == ["cpu"]

    api(scenario)


def test_invalid_ids_are_rejected_not_500():
    async def scenario(client):
        assert (await client.get("/autoscaling_groups/not-a-uuid")).status_code == 422
        assert (await client.get(f"/autoscaling_groups/{uuid.uuid4()}")).status_code == 404
        assert (await client.delete("/instances/123")).status_code == 422

    api(scenario)


def test_delete_group_marks_it():
    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db)
        resp = await client.delete(f"/autoscaling_groups/{group.id}")
        assert resp.status_code == 200 and resp.json()["marked_for_deletion"] is True

    api(scenario)


def hostname(group, inst):
    return f"{group.naming_template}-{str(inst.id)[-6:]}"


def test_scale_down_chosen_instance(monkeypatch):
    """drain + decrement: the group shrinks by exactly this VM, deleted by the controller once idle"""
    controller = make_controller()
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db, desired=3, min_size=1)
            instances = [await make_instance(db, group) for _ in range(3)]
        chosen = instances[1]
        params = {"drain": "true", "decrement_desired_capacity": "true"}

        resp = await client.delete(f"/instances/{chosen.instance_id}", params=params)
        assert resp.status_code == 202
        assert resp.json()["status"] == "terminating" and resp.json()["termination_requested"] == "drain"
        assert controller.job_checker.disabled == [hostname(group, chosen)]  # no new builds from now on
        assert controller._deleting == set()

        # a repeated request does not shrink the group twice
        assert (await client.delete(f"/instances/{chosen.instance_id}", params=params)).status_code == 202
        assert (await client.get(f"/autoscaling_groups/{group.id}")).json()["desired_capacity"] == 2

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

        resp = await client.delete(f"/instances/{inst.instance_id}")
        assert resp.status_code == 202 and resp.json()["termination_requested"] == "immediate"
        await settle(controller)

        assert controller.ovirt.destroyed == [str(inst.instance_id)]
        assert (await client.get(f"/instances/{inst.instance_id}")).status_code == 404
        # without decrement_desired_capacity the group gets a replacement
        assert (await client.get(f"/autoscaling_groups/{group.id}")).json()["desired_capacity"] == 2

    api(scenario)


def test_delete_on_standby_is_stored_for_the_active_controller(monkeypatch):
    controller = make_controller()
    monkeypatch.setattr(main, "controller", controller)

    async def scenario(client):
        async with get_db() as db:
            group = await make_group(db)
            inst = await make_instance(db, group)

        resp = await client.delete(f"/instances/{inst.instance_id}")
        assert resp.status_code == 202 and resp.json()["termination_requested"] == "immediate"
        assert controller._deleting == set()
        assert controller.job_checker.disabled == [hostname(group, inst)]

    api(scenario)


def test_health_and_metrics_endpoints():
    async def scenario(client):
        resp = await client.get("/healthz")
        assert resp.status_code == 503  # controller is not started in tests
        assert resp.json()["leader"] is False
        metrics = (await client.get("/metrics")).text
        assert "ovirt_autoscaler_up 0" in metrics

    api(scenario)


def test_profile_in_use_cannot_be_deleted():
    async def scenario(client):
        profile = (await client.post("/cluster_profiles", json={"cpu_max": 60, "ram_max": 110})).json()
        group = (await client.post("/autoscaling_groups", json=group_payload(profile["id"]))).json()

        resp = await client.delete(f"/cluster_profiles/{profile['id']}")
        assert resp.status_code == 409 and "runners" in resp.json()["detail"]

        assert (await client.delete(f"/autoscaling_groups/{group['id']}")).status_code == 200
        resp = await client.delete(f"/cluster_profiles/{profile['id']}")
        assert resp.status_code == 409 and "being deleted" in resp.json()["detail"]

        async with get_db() as db:
            await crud.finalize_autoscaling_group_deletion(db, group["id"])
        assert (await client.delete(f"/cluster_profiles/{profile['id']}")).status_code == 200
        assert (await client.delete(f"/cluster_profiles/{profile['id']}")).status_code == 404

    api(scenario)
