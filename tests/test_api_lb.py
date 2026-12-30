"""API v2 of stage 9: load balancer pools of groups, health checks and the instance maintenance
policy of groups, set-health, standby"""
import uuid

from ovirt_autoscaling.db import crud, lb_crud
from ovirt_autoscaling.db.database import get_db
from tests.conftest import FakeProvider, make_group, make_instance, requires_db, settle
from tests.test_api_lifecycle import api, group_with

pytestmark = requires_db


def test_groups_take_a_health_check_and_an_instance_maintenance_policy(monkeypatch):
    async def scenario(client, controller):
        group, _ = await group_with(n=0)
        got = (await client.get(f"/groups/{group.id}")).json()
        assert (got["health_check_type"], got["health_check_grace_period"]) == ("ovirt", 300)
        assert got["instance_maintenance_policy"] is None

        policy = {"min_healthy_percentage": 90, "max_healthy_percentage": 120}
        resp = await client.patch(f"/groups/{group.id}", json={"instance_maintenance_policy": policy,
                                                               "health_check_type": "lb"})
        assert resp.status_code == 200
        assert resp.json()["instance_maintenance_policy"] == policy and resp.json()["health_check_type"] == "lb"
        # other changes keep it; null removes it
        assert (await client.patch(f"/groups/{group.id}", json={"min_size": 0})).json()[
            "instance_maintenance_policy"] == policy
        resp = await client.patch(f"/groups/{group.id}", json={"instance_maintenance_policy": None})
        assert resp.json()["instance_maintenance_policy"] is None

        for bad in ({"min_healthy_percentage": 100, "max_healthy_percentage": 100},
                    {"min_healthy_percentage": 0, "max_healthy_percentage": 200},
                    {"min_healthy_percentage": 50, "max_healthy_percentage": 90},
                    {"min_healthy_percentage": 50}):
            resp = await client.patch(f"/groups/{group.id}", json={"instance_maintenance_policy": bad})
            assert resp.status_code == 422, bad
        assert (await client.patch(f"/groups/{group.id}", json={"health_check_type": "elb"})).status_code == 422

    api(scenario, monkeypatch)


def test_attaching_pools(monkeypatch):
    async def scenario(client, controller):
        provider: FakeProvider = controller.lb.client
        group, _ = await group_with(n=0)
        pool = provider.add_pool()

        resp = await client.post(f"/groups/{group.id}/load-balancers", json={"pool_id": pool, "protocol_port": 80})
        assert resp.status_code == 201, resp.text
        attachment = resp.json()
        # the subnet of the VIP, the load balancer of the pool
        assert attachment["subnet_id"] == FakeProvider.SUBNET
        assert attachment["loadbalancer_id"] == provider.pools[pool]["loadbalancers"][0]["id"]
        assert (attachment["state"], attachment["deregistration_delay"], attachment["warnings"]) == ("Added", 300, [])

        again = await client.post(f"/groups/{group.id}/load-balancers", json={"pool_id": pool, "protocol_port": 80})
        assert again.status_code == 409
        missing = await client.post(f"/groups/{group.id}/load-balancers",
                                    json={"pool_id": str(uuid.uuid4()), "protocol_port": 80})
        assert missing.status_code == 422 and "does not exist" in missing.json()["detail"]
        bad_subnet = await client.post(f"/groups/{group.id}/load-balancers",
                                       json={"pool_id": pool, "protocol_port": 81, "subnet_id": str(uuid.uuid4())})
        assert bad_subnet.status_code == 422

        # the VMs have no NIC on the network of the subnet: a warning
        controller.ovirt.networks = ("ovirtmgmt",)
        resp = await client.post(f"/groups/{group.id}/load-balancers", json={"pool_id": pool, "protocol_port": 443})
        assert resp.status_code == 201 and "no NIC on network ovn-web" in resp.json()["warnings"][0]

        provider.down = True
        down = await client.post(f"/groups/{group.id}/load-balancers", json={"pool_id": pool, "protocol_port": 8443})
        assert down.status_code == 502
        provider.down = False

        listed = (await client.get(f"/groups/{group.id}/load-balancers")).json()
        assert [a["protocol_port"] for a in listed] == [80, 443]

        resp = await client.patch(f"/load-balancer-attachments/{attachment['id']}", json={"deregistration_delay": 30})
        assert resp.json()["deregistration_delay"] == 30
        assert (await client.get(f"/load-balancer-attachments/{attachment['id']}/members")).json() == []

        resp = await client.delete(f"/load-balancer-attachments/{attachment['id']}")
        assert resp.status_code == 202 and resp.json()["state"] == "Removing"
        assert (await client.patch(f"/load-balancer-attachments/{attachment['id']}",
                                   json={"deregistration_delay": 5})).status_code == 409
        assert (await client.delete(f"/load-balancer-attachments/{uuid.uuid4()}")).status_code == 404

    api(scenario, monkeypatch)


def test_members_are_listed_with_their_counts(monkeypatch):
    async def scenario(client, controller):
        provider: FakeProvider = controller.lb.client
        group, instances = await group_with(n=2)
        for inst in instances:
            controller.ovirt.add_vm(inst.instance_id, f"web-{str(inst.id)[-6:]}")
        pool = provider.add_pool()
        attachment = (await client.post(f"/groups/{group.id}/load-balancers",
                                        json={"pool_id": pool, "protocol_port": 80})).json()
        await controller.lb.reconcile(group.id, group.name)

        members = (await client.get(f"/load-balancer-attachments/{attachment['id']}/members")).json()
        assert sorted(m["instance_id"] for m in members) == sorted(str(i.instance_id) for i in instances)
        assert {m["state"] for m in members} == {"InService"}
        [listed] = (await client.get(f"/groups/{group.id}/load-balancers")).json()
        assert listed["members"] == {"InService": 2}

    api(scenario, monkeypatch)


def test_set_health(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            group = await make_group(db, desired=2, grace=300)
            fresh = await make_instance(db, group, provisioned_ago=1)
            pending = await make_instance(db, group, status="image_locked", provisioned=False)

        url = f"/instances/{fresh.instance_id}/set-health"
        resp = await client.post(url, json={"health_status": "Unhealthy"})
        assert resp.status_code == 409 and "grace period" in resp.json()["detail"]
        for _ in range(2):  # the second one changes nothing
            resp = await client.post(url, json={"health_status": "Unhealthy", "should_respect_grace_period": False})
            assert resp.status_code == 200
        assert (resp.json()["health_status"], resp.json()["health_status_reason"]) == ("Unhealthy", "Set via the API")
        resp = await client.post(url, json={"health_status": "Healthy"})
        assert resp.json()["health_status"] == "Healthy"

        # one event per change, among the events of the VM
        await settle(controller)
        unhealthy, healthy = controller.ovirt.events
        assert "is unhealthy and is replaced: Set via the API" in unhealthy and "is not replaced" in healthy
        assert set(controller.ovirt.event_vms.values()) == {str(fresh.instance_id)}

        assert (await client.post(f"/instances/{pending.instance_id}/set-health",
                                  json={"health_status": "Unhealthy"})).status_code == 409
        assert (await client.post(f"/instances/{uuid.uuid4()}/set-health",
                                  json={"health_status": "Unhealthy"})).status_code == 404

    api(scenario, monkeypatch)


def test_standby(monkeypatch):
    async def scenario(client, controller):
        async with get_db() as db:
            group = await make_group(db, min_size=1, max_size=2, desired=2)
            first, second = [await make_instance(db, group) for _ in range(2)]

        resp = await client.post(f"/instances/{first.instance_id}/enter-standby",
                                 json={"decrement_desired_capacity": True})
        assert resp.status_code == 200
        # no pools: in standby right away
        assert (resp.json()["lifecycle_state"], resp.json()["status"]) == ("Standby", "standby")
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 1
        # at min_size
        resp = await client.post(f"/instances/{second.instance_id}/enter-standby",
                                 json={"decrement_desired_capacity": True})
        assert resp.status_code == 409 and "min_size" in resp.json()["detail"]
        # only from standby
        assert (await client.post(f"/instances/{second.instance_id}/exit-standby")).status_code == 409

        resp = await client.post(f"/instances/{first.instance_id}/exit-standby")
        assert resp.status_code == 200 and resp.json()["lifecycle_state"] == "Pending"
        async with get_db() as db:
            assert (await crud.get_autoscaling_group(db, group.id)).desired_capacity == 2

        # without decrement the group launches a replacement; at max_size it cannot come back
        async with get_db() as db:
            await crud.update_instance(db, first.instance_id, {"lifecycle_state": "InService"})
        await client.post(f"/instances/{first.instance_id}/enter-standby", json={})
        resp = await client.post(f"/instances/{first.instance_id}/exit-standby")
        assert resp.status_code == 409 and "max_size" in resp.json()["detail"]

        activities = (await client.get(f"/groups/{group.id}/activities")).json()
        assert {"enter_standby", "exit_standby"} <= {a["activity"] for a in activities}

    api(scenario, monkeypatch)


def test_detach_with_members_answers_a_detaching_instance(monkeypatch):
    async def scenario(client, controller):
        provider: FakeProvider = controller.lb.client
        group, instances = await group_with(n=2)
        for inst in instances:
            controller.ovirt.add_vm(inst.instance_id, f"web-{str(inst.id)[-6:]}")
        pool = provider.add_pool()
        async with get_db() as db:
            await lb_crud.create_attachment(db, group.id, {"pool_id": pool, "protocol_port": 80,
                                                           "subnet_id": FakeProvider.SUBNET})
        await controller.lb.reconcile(group.id, group.name)

        resp = await client.post(f"/instances/{instances[0].instance_id}/detach", json={})
        assert resp.status_code == 200 and resp.json()["lifecycle_state"] == "Detaching"
        # a Detaching instance is neither removed nor detached again
        assert (await client.post(f"/instances/{instances[0].instance_id}/detach", json={})).status_code == 409
        assert (await client.delete(f"/instances/{instances[0].instance_id}")).status_code == 409

    api(scenario, monkeypatch)
