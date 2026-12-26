"""API v2 of stage 10: instance refreshes, the maximum instance lifetime of groups"""
import uuid

from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from tests.conftest import make_group, make_instance, make_launch_template, requires_db
from tests.test_api_lifecycle import api

pytestmark = requires_db


async def group_on_v1(**kwargs):
    async with get_db() as db:
        lt = await make_launch_template(db)
        await crud.create_launch_template_version(db, lt.id, {"template_id": uuid.uuid4(), "cpu": 4}, None)
        group = await make_group(db, launch_template=lt, version="1", **kwargs)
        await make_instance(db, group, launch=(lt.id, 1))
    return group, lt


def test_starting_a_refresh_sets_the_desired_configuration_and_resolves_the_preferences(monkeypatch):
    async def scenario(client, controller):
        group, lt = await group_on_v1(grace=120, maintenance=(80, 120))
        path = f"/groups/{group.id}/instance-refreshes"
        desired = {"launch_template_id": str(lt.id), "launch_template_version": "2"}

        resp = await client.post(path, json={"desired_configuration": desired,
                                             "preferences": {"max_healthy_percentage": 150, "auto_rollback": True,
                                                             "checkpoint_percentages": [20, 100]}})
        assert resp.status_code == 201, resp.text
        refresh = resp.json()
        assert (refresh["status"], refresh["percentage_complete"], refresh["start_time"]) == ("Pending", 0, None)
        assert refresh["desired_configuration"] == desired
        assert refresh["rollback_configuration"] == {"launch_template_id": str(lt.id), "launch_template_version": "1"}
        assert refresh["preferences"] == {
            "min_healthy_percentage": 80, "max_healthy_percentage": 150, "instance_warmup": 120,
            "skip_matching": False, "checkpoint_percentages": [20, 100], "checkpoint_delay": 3600,
            "auto_rollback": True, "scale_in_protected_instances": "Ignore"}
        assert (await client.get(f"/groups/{group.id}")).json()["launch_template_version"] == "2"

        # one active refresh a group; its launch template does not change meanwhile
        assert (await client.post(path, json={})).status_code == 409
        resp = await client.patch(f"/groups/{group.id}", json={"launch_template_version": "1"})
        assert resp.status_code == 409 and "instance refresh" in resp.json()["detail"]
        assert (await client.patch(f"/groups/{group.id}", json={"min_size": 0})).status_code == 200

        assert (await client.get(f"/instance-refreshes/{refresh['id']}")).json()["id"] == refresh["id"]
        assert (await client.get(f"/instance-refreshes/{uuid.uuid4()}")).status_code == 404
        assert (await client.post(f"/groups/{uuid.uuid4()}/instance-refreshes", json={})).status_code == 404

        resp = await client.post(f"/instance-refreshes/{refresh['id']}/rollback")
        assert resp.status_code == 200 and resp.json()["status"] == "RollbackInProgress"
        assert (await client.get(f"/groups/{group.id}")).json()["launch_template_version"] == "1"
        assert (await client.post(f"/instance-refreshes/{refresh['id']}/cancel")).status_code == 409
        assert (await client.post(f"/instance-refreshes/{refresh['id']}/rollback")).status_code == 409

    api(scenario, monkeypatch)


def test_preferences_are_validated(monkeypatch):
    async def scenario(client, controller):
        group, lt = await group_on_v1()
        path = f"/groups/{group.id}/instance-refreshes"
        bad = [
            {"preferences": {"min_healthy_percentage": 100}},                    # with the default max 100
            {"preferences": {"min_healthy_percentage": 0, "max_healthy_percentage": 200}},
            {"preferences": {"max_healthy_percentage": 90}},
            {"preferences": {"checkpoint_percentages": [50]}},
            {"preferences": {"checkpoint_percentages": [50, 20, 100]}},
            {"preferences": {"checkpoint_percentages": []}},
            {"preferences": {"instance_warmup": 7201}},
            {"preferences": {"auto_rollback": True}},                            # nothing to roll back to
            {"preferences": {"scale_in_protected_instances": "Skip"}},
            {"desired_configuration": {"launch_template_id": str(lt.id), "launch_template_version": "3"}},
            {"desired_configuration": {"launch_template_id": str(uuid.uuid4())}},
        ]
        for body in bad:
            assert (await client.post(path, json=body)).status_code == 422, body

        resp = await client.post(path, json={})
        assert resp.status_code == 201
        refresh = resp.json()
        assert refresh["desired_configuration"] is None and refresh["rollback_configuration"] is None
        assert (refresh["preferences"]["min_healthy_percentage"], refresh["preferences"]["max_healthy_percentage"],
                refresh["preferences"]["instance_warmup"]) == (90, 100, 300)
        # no desired configuration: nothing to roll back to
        assert (await client.post(f"/instance-refreshes/{refresh['id']}/rollback")).status_code == 409

    api(scenario, monkeypatch)


def test_cancel_and_the_history_of_a_group(monkeypatch):
    async def scenario(client, controller):
        group, lt = await group_on_v1()
        path = f"/groups/{group.id}/instance-refreshes"
        first = (await client.post(path, json={})).json()
        resp = await client.post(f"/instance-refreshes/{first['id']}/cancel")
        assert resp.status_code == 200
        assert (resp.json()["status"], resp.json()["end_time"] is not None) == ("Cancelled", True)
        assert (await client.post(f"/instance-refreshes/{first['id']}/cancel")).status_code == 409

        second = (await client.post(path, json={})).json()
        listed = (await client.get(path)).json()
        assert [r["id"] for r in listed] == [second["id"], first["id"]]
        assert (await client.get(f"/groups/{uuid.uuid4()}/instance-refreshes")).status_code == 404

        # deleting the group cancels the refresh that has not ended
        assert (await client.delete(f"/groups/{group.id}")).status_code == 202
        assert (await client.get(f"/instance-refreshes/{second['id']}")).json()["status"] == "Cancelled"

    api(scenario, monkeypatch)


def test_the_maximum_instance_lifetime_of_groups(monkeypatch):
    async def scenario(client, controller):
        group, _ = await group_on_v1()
        path = f"/groups/{group.id}"
        assert (await client.get(path)).json()["max_instance_lifetime"] is None
        assert (await client.patch(path, json={"max_instance_lifetime": 86400})).json()["max_instance_lifetime"] == 86400
        for bad in (3600, 31536001, -1):
            assert (await client.patch(path, json={"max_instance_lifetime": bad})).status_code == 422, bad
        assert (await client.patch(path, json={"max_instance_lifetime": 0})).json()["max_instance_lifetime"] is None
        await client.patch(path, json={"max_instance_lifetime": 604800})
        assert (await client.patch(path, json={"max_instance_lifetime": None})).json()["max_instance_lifetime"] is None

        instances = (await client.get(f"/groups/{group.id}/instances")).json()
        assert instances and all(i["rebalance_recommended_at"] is None for i in instances)

    api(scenario, monkeypatch)
