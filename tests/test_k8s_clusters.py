"""Several Kubernetes clusters: connections, the registry of clients, the protection of 5.3"""
import asyncio
import base64
import json
import logging
from datetime import datetime, timedelta, timezone

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from ovirt_autoscaling import config, secret_box
from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.db import crud, k8s_crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.k8s import KubernetesClient, KubernetesError
from ovirt_autoscaling.k8s_clusters import KubernetesClusters
from tests.conftest import (
    FakeKubernetes,
    FakeMetrics,
    FakeOVirt,
    fake_clusters,
    make_controller,
    make_group,
    make_instance,
    make_rule,
    requires_db,
    run_with_db,
    settle,
)
from tests.test_api import api, group_payload, make_launch, make_profile
from tests.test_controller import load, name_vms
from tests.test_k8s import FakeApi, node

CA_DATA = base64.b64encode(b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n").decode()


def jwt(exp: datetime | None) -> str:
    def part(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")
    claims = {"sub": "system:serviceaccount:kube-system:ovirt-autoscaling"}
    if exp is not None:
        claims["exp"] = int(exp.timestamp())
    return f"{part({'alg': 'RS256'})}.{part(claims)}.c2ln"


def vm_name(group, inst):
    return f"{group.naming_template}-{str(inst.id)[-6:]}"


async def make_cluster(db, name="ovks", token="sa-token", **values):
    return await k8s_crud.create_cluster(db, {"name": name, "description": None, "api_url": "https://k8s.test:6443",
                                              "ca_data": None, "token": token, **values})


async def k8s_group(db, count, cluster=None, desired=None, name="nodes", **kwargs):
    group = await make_group(db, desired=count if desired is None else desired, naming=name, name=name, soft=False,
                             kubernetes_node=True, kubernetes_cluster_id=cluster.id if cluster else None, **kwargs)
    return group, [await make_instance(db, group) for _ in range(count)]


async def cycle(controller, *groups):
    for group in groups:
        await controller.evaluate_and_scale(str(group.id))
    await settle(controller)


# ---- the client: the UID of the cluster, redirects, the check ----

class ClusterApi(FakeApi):
    """FakeApi with /version, the namespace kube-system and SelfSubjectAccessReview"""

    def __init__(self, uid="uid-1"):
        super().__init__()
        self.uid = uid
        self.uid_status = 200
        self.version_status = 200
        self.denied: set[tuple[str, str]] = set()    # (resource[/subresource], verb)
        self.reviews_status = 201
        self.calls: list[str] = []

    def app(self):
        app = super().app()
        app.router.add_get("/version", self.version)
        app.router.add_get("/api/v1/namespaces/kube-system", self.kube_system)
        app.router.add_post("/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", self.review)
        app.middlewares.append(self.record)
        return app

    @web.middleware
    async def record(self, request, handler):
        self.calls.append(f"{request.method} {request.path}")
        return await handler(request)

    async def version(self, request):
        self._seen(request)
        if self.version_status != 200:
            return web.json_response({"message": "Unauthorized"}, status=self.version_status)
        return web.json_response({"gitVersion": "v1.31.2"})

    async def kube_system(self, request):
        self._seen(request)
        if self.uid_status != 200:
            return web.json_response({"message": "forbidden"}, status=self.uid_status)
        return web.json_response({"metadata": {"name": "kube-system", "uid": self.uid}})

    async def review(self, request):
        self._seen(request)
        if self.reviews_status != 201:
            return web.json_response({"message": "forbidden"}, status=self.reviews_status)
        attributes = (await request.json())["spec"]["resourceAttributes"]
        what = attributes["resource"] + (f"/{attributes['subresource']}" if attributes.get("subresource") else "")
        allowed = (what, attributes["verb"]) not in self.denied
        return web.json_response({"status": {"allowed": allowed}}, status=201)


def with_cluster(api, fn, **client_args):
    async def run():
        server = TestServer(api.app())
        await server.start_server()
        client = KubernetesClient(url=str(server.make_url("")), token="secret-token", ca_data="", timeout=5,
                                  **client_args)
        try:
            return await fn(client)
        finally:
            await client.close()
            await server.close()
    return asyncio.run(run())


def test_another_cluster_at_the_address_gets_no_request():
    api = ClusterApi(uid="uid-other")
    api.nodes["n1"] = node("n1")

    async def scenario(client):
        with pytest.raises(KubernetesError, match="another cluster"):
            await client.get_node("n1")
        assert await client.set_unschedulable("n1", True) is False
        assert await client.delete_node("n1") is False

    with_cluster(api, scenario, expected_uid="uid-1", name="ovks")
    assert api.calls == ["GET /api/v1/namespaces/kube-system"]
    assert api.patches == [] and api.deleted == []


def test_the_uid_is_checked_once_remembered_first_and_skipped_when_forbidden(caplog):
    api = ClusterApi()
    api.nodes["n1"] = node("n1")
    seen = []

    async def remember(uid):
        seen.append(uid)
        return uid

    async def twice(client):
        await client.get_node("n1")
        await client.get_node("n1")

    with_cluster(api, twice, on_uid=remember)
    assert seen == ["uid-1"]
    assert api.calls == ["GET /api/v1/namespaces/kube-system", "GET /api/v1/nodes/n1", "GET /api/v1/nodes/n1"]

    api.calls.clear()
    api.uid_status = 403
    with caplog.at_level(logging.WARNING):
        with_cluster(api, twice, expected_uid="uid-1")
    assert api.calls.count("GET /api/v1/nodes/n1") == 2
    assert "cannot be read" in caplog.text


def test_the_uid_is_checked_again_before_a_change_once_the_last_check_is_old(monkeypatch):
    """Found on the stand: another cluster put at the address after the first check got a cordon"""
    api = ClusterApi()
    api.nodes["n1"] = node("n1")

    async def scenario(client):
        assert await client.set_unschedulable("n1", True) is True
        api.uid = "uid-other"
        # reads and changes within check-interval of the last check go on
        await client.get_node("n1")
        assert await client.set_unschedulable("n1", False) is True
        monkeypatch.setattr(config, "K8S_CHECK_INTERVAL", 0)
        await client.get_node("n1")
        assert await client.set_unschedulable("n1", True) is False
        with pytest.raises(KubernetesError, match="another cluster"):
            await client.get_node("n1")

    with_cluster(api, scenario, expected_uid="uid-1")
    assert [patch[2]["spec"]["unschedulable"] for patch in api.patches] == [True, False]
    assert api.calls.count("GET /api/v1/namespaces/kube-system") == 2


def test_the_token_does_not_follow_redirects():
    elsewhere = FakeApi()
    elsewhere.nodes["n1"] = node("n1")

    async def run():
        target = TestServer(elsewhere.app())
        await target.start_server()
        moved = web.Application()

        async def redirect(request):
            raise web.HTTPFound(str(target.make_url(request.path)))

        moved.router.add_get("/api/v1/nodes/{name}", redirect)
        server = TestServer(moved)
        await server.start_server()
        client = KubernetesClient(url=str(server.make_url("")), token="secret-token", ca_data="", timeout=5)
        try:
            with pytest.raises(KubernetesError, match="302"):
                await client.get_node("n1")
        finally:
            await client.close()
            await server.close()
            await target.close()

    asyncio.run(run())
    assert elsewhere.tokens == set()


def test_check_tells_the_state_of_the_connection():
    def check(api, **client_args):
        return with_cluster(api, lambda client: client.check(), **client_args)

    api = ClusterApi()
    ready = check(api)
    assert (ready["status"], ready["kubernetes_version"], ready["cluster_uid"]) == ("Ready", "v1.31.2", "uid-1")
    assert ready["missing_permissions"] == [] and ready["status_reason"] is None

    api.denied = {("pods/eviction", "create"), ("namespaces", "get")}
    forbidden = check(api)
    assert forbidden["status"] == "Forbidden"
    assert forbidden["missing_permissions"] == ["create pods/eviction", "get namespaces kube-system"]

    api.denied = set()
    api.reviews_status = 403
    unknown = check(api)
    assert unknown["status"] == "Ready" and "could not be checked" in unknown["status_reason"]

    api.reviews_status = 201
    assert check(api, expected_uid="uid-0")["status"] == "Mismatch"
    api.version_status = 401
    assert check(api)["status"] == "Unauthorized"
    assert "secret-token" not in json.dumps(check(api))

    async def down(client):
        return await client.check()
    unreachable = asyncio.run(down(KubernetesClient(url="https://127.0.0.1:1", token="t", ca_data="", timeout=2)))
    assert unreachable["status"] == "Unreachable"


# ---- connections in the database ----

def test_api_url_ca_data_and_token_expiry_are_checked():
    assert k8s_crud.check_api_url("https://203.0.113.10:6443/") == "https://203.0.113.10:6443"
    for url in ("http://k8s:6443", "https://k8s:6443/api", "https://k8s?x=1", "https://u:p@k8s", "k8s:6443"):
        with pytest.raises(ValueError):
            k8s_crud.check_api_url(url)
    assert k8s_crud.check_ca_data(CA_DATA) == CA_DATA
    for bad in ("not base64!", base64.b64encode(b"hello").decode()):
        with pytest.raises(ValueError):
            k8s_crud.check_ca_data(bad)
    exp = datetime(2027, 3, 1, tzinfo=timezone.utc)
    assert k8s_crud.token_expires_at(jwt(exp)) == exp
    assert k8s_crud.token_expires_at(jwt(None)) is None
    assert k8s_crud.token_expires_at("opaque-token") is None


@requires_db
def test_the_token_is_stored_encrypted_and_its_change_makes_a_new_revision():
    async def scenario():
        async with get_db() as db:
            cluster = await make_cluster(db, token="sa-token-1")
            assert (cluster.status, cluster.revision) == ("Ready", 1)
            assert secret_box.is_encrypted(cluster.token) and secret_box.reveal(cluster.token) == "sa-token-1"

            same = await k8s_crud.update_cluster(db, cluster.id, {"description": "prod"})
            assert same.revision == 1
            rotated = await k8s_crud.update_cluster(db, cluster.id, {"token": "sa-token-2"})
            assert rotated.revision == 2 and secret_box.reveal(rotated.token) == "sa-token-2"
            removed = await k8s_crud.update_cluster(db, cluster.id, {"token": ""})
            assert (removed.revision, removed.token, removed.status) == (3, None, "Pending")

            pending = await make_cluster(db, name="later", token=None)
            assert pending.status == "Pending"
            with pytest.raises(crud.Conflict):
                await make_cluster(db, name="later")

    run_with_db(scenario)


# ---- the registry ----

@requires_db
def test_the_registry_blocks_pending_and_mismatched_clusters():
    async def scenario():
        async with get_db() as db:
            pending = await make_cluster(db, name="pending", token=None)
            other = await make_cluster(db, name="other")
            other.status = "Mismatch"
            await db.commit()
        registry = fake_clusters(clusters={pending.id: FakeKubernetes(), other.id: FakeKubernetes()})
        for cluster in (pending, other):
            with pytest.raises(KubernetesError):
                await registry.client(str(cluster.id))
        with pytest.raises(KubernetesError, match="does not exist"):
            await registry.client("6d0d7a52-2b7f-4f0e-9a43-8a8f2a4c1d00")
        assert registry.made == []
        assert await registry.client(None) is registry.default

    run_with_db(scenario)


class SlowApi(ClusterApi):
    """GET /api/v1/nodes/slow answers once release is set"""

    def __init__(self):
        super().__init__()
        self.release = asyncio.Event()
        self.started = asyncio.Event()
        self.node_tokens: list[tuple[str, str]] = []

    async def get_node(self, request):
        name = request.match_info["name"]
        self.node_tokens.append((name, request.headers.get("Authorization")))
        if name == "slow":
            self.started.set()
            await self.release.wait()
        return await super().get_node(request)


@requires_db
def test_a_new_token_is_used_from_the_next_request_and_a_started_one_ends_with_the_old():
    async def scenario():
        api = SlowApi()
        api.nodes = {"slow": node("slow"), "n1": node("n1")}
        server = TestServer(api.app())
        await server.start_server()
        try:
            async with get_db() as db:
                cluster = await make_cluster(db, token="old-token", api_url=str(server.make_url("")).rstrip("/"))
            registry = KubernetesClusters(FakeKubernetes())
            old = await registry.client(str(cluster.id))
            started = asyncio.create_task(old.get_node("slow"))
            await api.started.wait()

            async with get_db() as db:
                await k8s_crud.update_cluster(db, cluster.id, {"token": "new-token"})
            new = await registry.client(str(cluster.id))
            assert new is not old
            assert await new.get_node("n1") is not None
            assert not old._session.closed

            api.release.set()
            assert await started is not None
            assert old._session.closed
            assert api.node_tokens == [("slow", "Bearer old-token"), ("n1", "Bearer new-token")]
            async with get_db() as db:
                assert (await k8s_crud.get_cluster(db, cluster.id)).cluster_uid == "uid-1"
            assert await registry.client(str(cluster.id)) is new
            await registry.close()
        finally:
            await server.close()

    run_with_db(scenario)


@requires_db
def test_a_mismatch_met_by_a_request_blocks_the_cluster():
    async def scenario():
        api = ClusterApi(uid="uid-other")
        api.nodes = {"n1": node("n1")}
        server = TestServer(api.app())
        await server.start_server()
        try:
            async with get_db() as db:
                cluster = await make_cluster(db, api_url=str(server.make_url("")).rstrip("/"))
                cluster.cluster_uid = "uid-1"
                await db.commit()
            registry = KubernetesClusters(FakeKubernetes())
            client = await registry.client(str(cluster.id))
            assert await client.set_unschedulable("n1", True) is False
            with pytest.raises(KubernetesError, match="another cluster"):
                await registry.client(str(cluster.id))
            with pytest.raises(KubernetesError, match="Mismatch"):
                await registry.client(str(cluster.id))
            async with get_db() as db:
                assert (await k8s_crud.get_cluster(db, cluster.id)).status == "Mismatch"
            assert api.patches == []
            await registry.close()
        finally:
            await server.close()

    run_with_db(scenario)


# ---- groups of several clusters ----

@requires_db
def test_groups_of_two_clusters_reach_only_their_own_nodes():
    async def scenario():
        async with get_db() as db:
            a, b = await make_cluster(db, name="a"), await make_cluster(db, name="b")
            group_a, instances_a = await k8s_group(db, 2, a, name="ga")
            group_b, instances_b = await k8s_group(db, 2, b, name="gb")
            for group in (group_a, group_b):
                await make_rule(db, group, "cpu_requests", "<", 40)
        ovirt = FakeOVirt()
        name_vms(ovirt, group_a, instances_a)
        name_vms(ovirt, group_b, instances_b)
        fake_a, fake_b, default = FakeKubernetes("a"), FakeKubernetes("b"), FakeKubernetes()
        controller = make_controller(ovirt=ovirt, metrics=FakeMetrics({"cpu_requests": 5.0}), k8s=default,
                                     clusters={a.id: fake_a, b.id: fake_b})

        await cycle(controller, group_a, group_b)
        await cycle(controller, group_a, group_b)
        names_a = {vm_name(group_a, inst) for inst in instances_a}
        names_b = {vm_name(group_b, inst) for inst in instances_b}
        assert len(fake_a.cordoned) == 1 and set(fake_a.cordoned) <= names_a
        assert len(fake_b.cordoned) == 1 and set(fake_b.cordoned) <= names_b
        assert fake_a.deleted == fake_a.cordoned and fake_b.deleted == fake_b.cordoned
        assert default.cordoned == [] and default.deleted == []
        assert len(ovirt.destroyed) == 2

    run_with_db(scenario)


@requires_db
def test_an_unreachable_cluster_holds_only_its_own_groups():
    async def scenario():
        async with get_db() as db:
            a, b = await make_cluster(db, name="a"), await make_cluster(db, name="b")
            group_a, instances_a = await k8s_group(db, 2, a, name="ga")
            group_b, instances_b = await k8s_group(db, 2, b, name="gb")
            for group in (group_a, group_b):
                await make_rule(db, group, "cpu_requests", "<", 40)
        ovirt = FakeOVirt()
        name_vms(ovirt, group_a, instances_a)
        name_vms(ovirt, group_b, instances_b)
        fake_a, fake_b = FakeKubernetes("a"), FakeKubernetes("b")
        fake_a.error = ConnectionError("api down")
        controller = make_controller(ovirt=ovirt, metrics=FakeMetrics({"cpu_requests": 5.0}),
                                     clusters={a.id: fake_a, b.id: fake_b})

        await cycle(controller, group_a, group_b)
        assert (await load(group_a.id))[0].desired_capacity == 2
        assert (await load(group_b.id))[0].desired_capacity == 1
        assert fake_a.cordoned == [] and len(fake_b.cordoned) == 1

    run_with_db(scenario)


@requires_db
def test_every_removal_deletes_the_node_in_the_cluster_of_its_group(monkeypatch):
    monkeypatch.setattr(config, "K8S_NODE_DELETE_INTERVAL", 0)

    async def scenario():
        async with get_db() as db:
            a = await make_cluster(db, name="a")
            group, instances = await k8s_group(db, 2, a, name="ga", desired=2)
            failed = await make_instance(db, group, status="failed", created_ago=24 * 3600)
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [*instances, failed])
        fake_a, default = FakeKubernetes("a"), FakeKubernetes()
        controller = make_controller(ovirt=ovirt, k8s=default, clusters={a.id: fake_a})
        controller.is_leader = True

        await controller.cleanup_failed_instances()
        await settle(controller)
        assert fake_a.deleted == [vm_name(group, failed)]

        async with get_db() as db:
            await crud.request_instance_termination(db, str(instances[0].instance_id), "immediate", True)
        assert controller.terminate_instance(str(instances[0].instance_id))
        await settle(controller)
        assert fake_a.deleted[-1] == vm_name(group, instances[0])

        async with get_db() as db:
            await crud.mark_autoscaling_group_for_deletion(db, group.id)
        await controller.delete_group(str(group.id))
        await settle(controller)
        assert sorted(fake_a.deleted) == sorted(vm_name(group, inst) for inst in [*instances, failed])
        assert default.deleted == []

    run_with_db(scenario)


@requires_db
def test_a_pending_cluster_launches_vms_and_holds_drains():
    async def scenario():
        async with get_db() as db:
            pending = await make_cluster(db, name="ovks", token=None)
            group, _ = await k8s_group(db, 0, pending, desired=2, name="workers")
            draining = await make_instance(db, group, status="terminating")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [draining])
        controller = make_controller(ovirt=ovirt, clusters={pending.id: FakeKubernetes("ovks")})

        await cycle(controller, group)
        _, instances = await load(group.id)
        assert len([inst for inst in instances if inst.status != "terminating"]) == 2
        assert ovirt.destroyed == []
        assert controller.kubernetes.made == []

    run_with_db(scenario)


# ---- 5.3: a group whose nodes are not in its cluster ----

@requires_db
def test_no_node_of_the_group_in_its_cluster_holds_scale_in_and_drains():
    async def scenario():
        async with get_db() as db:
            group, instances = await k8s_group(db, 2)
            await make_rule(db, group, "cpu_requests", "<", 40)
        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        k8s = FakeKubernetes()
        k8s.missing = {vm_name(group, inst) for inst in instances}
        controller = make_controller(ovirt=ovirt, metrics=FakeMetrics({"cpu_requests": 5.0}), k8s=k8s)

        await cycle(controller, group)
        assert (await load(group.id))[0].desired_capacity == 2
        assert k8s.cordoned == []
        assert any("No node of the group is found" in event for event in ovirt.events)

    run_with_db(scenario)


@requires_db
def test_a_draining_node_that_is_missing_goes_only_when_others_are_found_or_by_force():
    async def scenario():
        async with get_db() as db:
            group, _ = await k8s_group(db, 0, desired=0, min_size=0)
            first = await make_instance(db, group, status="terminating")
            second = await make_instance(db, group, status="terminating")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [first, second])
        k8s = FakeKubernetes()
        k8s.missing = {vm_name(group, first), vm_name(group, second)}
        controller = make_controller(ovirt=ovirt, k8s=k8s)
        controller.is_leader = True

        await cycle(controller, group)
        assert ovirt.destroyed == []

        # another node of the group is in the cluster: the missing one has no pods
        k8s.missing = {vm_name(group, first)}
        k8s.pods[vm_name(group, second)] = 3
        await cycle(controller, group)
        assert ovirt.destroyed == [str(first.instance_id)]

        # force still deletes
        k8s.missing = {vm_name(group, second)}
        async with get_db() as db:
            await crud.request_instance_termination(db, str(second.instance_id), "immediate", False)
        assert controller.terminate_instance(str(second.instance_id))
        await settle(controller)
        assert ovirt.destroyed == [str(first.instance_id), str(second.instance_id)]

    run_with_db(scenario)


@requires_db
def test_a_draining_node_that_is_missing_goes_when_its_vm_is_down():
    async def scenario():
        async with get_db() as db:
            group, _ = await k8s_group(db, 0, desired=0, min_size=0)
            stopped = await make_instance(db, group, status="terminating")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, [stopped])
        ovirt.vms[str(stopped.instance_id)].status = "down"
        k8s = FakeKubernetes()
        k8s.missing = {vm_name(group, stopped)}
        controller = make_controller(ovirt=ovirt, k8s=k8s)

        await cycle(controller, group)
        assert ovirt.destroyed == [str(stopped.instance_id)]

    run_with_db(scenario)


# ---- checks of the connections ----

@requires_db
def test_checks_store_the_state_report_changes_and_set_the_metric(monkeypatch):
    async def scenario():
        async with get_db() as db:
            cluster = await make_cluster(db, name="ovks", token=jwt(datetime.now(timezone.utc) + timedelta(days=3)))
            await make_cluster(db, name="later", token=None)
        controller = make_controller()
        results = iter([
            {"status": "Ready", "status_reason": None, "kubernetes_version": "v1.31.2", "cluster_uid": "uid-1",
             "missing_permissions": []},
            {"status": "Unreachable", "status_reason": "timeout", "kubernetes_version": None, "cluster_uid": None,
             "missing_permissions": []},
        ])

        async def check(self):
            return next(results)

        monkeypatch.setattr(KubernetesClient, "check", check)
        await controller.check_kubernetes_clusters()
        async with get_db() as db:
            row = await k8s_crud.get_cluster(db, cluster.id)
            assert (row.status, row.status_reason, row.cluster_uid, row.kubernetes_version) == (
                "Ready", None, "uid-1", "v1.31.2")
            assert row.checked_at is not None and row.updated_at == cluster.updated_at
        assert 'ovirt_autoscaler_kubernetes_cluster_up{cluster="ovks"} 1' in controller.render_metrics()
        assert 'ovirt_autoscaler_kubernetes_cluster_up{cluster="later"} 0' in controller.render_metrics()

        await controller.check_kubernetes_clusters()
        await settle(controller)
        assert 'ovirt_autoscaler_kubernetes_cluster_up{cluster="ovks"} 0' in controller.render_metrics()
        events = controller.ovirt.events
        assert any("Kubernetes cluster ovks: Unreachable (timeout)" in event for event in events)
        assert any("The token of the Kubernetes cluster ovks expires" in event for event in events)

        # found on the stand: a new token mends the connection, and that is reported too
        async with get_db() as db:
            await k8s_crud.update_cluster(db, cluster.id, {"token": "sa-token-2"})
        results = iter([{"status": "Ready", "status_reason": None, "kubernetes_version": "v1.31.2",
                         "cluster_uid": "uid-1", "missing_permissions": []}])
        await controller.check_kubernetes_cluster(str(cluster.id))
        await settle(controller)
        assert controller.ovirt.events[-1].endswith("Kubernetes cluster ovks: Ready")

    run_with_db(scenario)


# ---- API ----

def cluster_payload(**overrides):
    return {"name": "ovks-prod", "api_url": "https://203.0.113.10:6443", "ca_data": CA_DATA, **overrides}


@requires_db
def test_api_of_kubernetes_clusters(caplog):
    token = jwt(datetime(2027, 3, 1, tzinfo=timezone.utc))

    async def scenario(client):
        created = await client.post("/kubernetes-clusters", json=cluster_payload(token=token))
        assert created.status_code == 201, created.text
        cluster = created.json()
        assert cluster["token_set"] is True and cluster["status"] == "Ready" and cluster["revision"] == 1
        assert cluster["token_expires_at"].startswith("2027-03-01T00:00:00")
        assert "token" not in cluster

        assert (await client.post("/kubernetes-clusters", json=cluster_payload())).status_code == 409
        for bad in ({"api_url": "http://203.0.113.10:6443"}, {"api_url": "https://k8s:6443/api"},
                    {"ca_data": "bm90IGEgY2VydA=="}):
            assert (await client.post("/kubernetes-clusters", json=cluster_payload(name="x", **bad))).status_code == 422
        pending = (await client.post("/kubernetes-clusters", json=cluster_payload(name="later"))).json()
        assert (pending["status"], pending["token_set"]) == ("Pending", False)

        path = f"/kubernetes-clusters/{cluster['id']}"
        kept = (await client.patch(path, json={"description": "prod"})).json()
        assert (kept["token_set"], kept["revision"]) == (True, 1)
        rotated = (await client.patch(path, json={"token": "opaque"})).json()
        assert (rotated["revision"], rotated["token_expires_at"]) == (2, None)
        assert (await client.patch(path, json={"name": "later"})).status_code == 409
        assert (await client.patch(path, json={"api_url": None})).status_code == 422

        tested = (await client.post(f"/kubernetes-clusters/{pending['id']}/test")).json()
        assert tested == {"status": "Pending", "status_reason": "No token", "kubernetes_version": None,
                          "cluster_uid": None, "missing_permissions": []}

        # groups
        profile = await make_profile(client, cpu_max=64, ram_max=256)
        launch = await make_launch(cpu=8, memory_gb=32)
        assert (await client.post("/groups", json=group_payload(
            profile["id"], launch, kubernetes_cluster_id=cluster["id"]))).status_code == 422
        assert (await client.post("/groups", json=group_payload(
            profile["id"], launch, kubernetes_node=True,
            kubernetes_cluster_id="6d0d7a52-2b7f-4f0e-9a43-8a8f2a4c1d00"))).status_code == 422
        group = (await client.post("/groups", json=group_payload(
            profile["id"], launch, kubernetes_node=True, kubernetes_cluster_id=cluster["id"]))).json()
        assert group["kubernetes_cluster_id"] == cluster["id"]
        assert (await client.get(path)).json()["used_by"] == ["runners"]
        assert (await client.delete(path)).status_code == 409
        assert (await client.patch(f"/groups/{group['id']}", json={"kubernetes_node": False})).status_code == 422

        # an empty group moves freely; null: back to [KUBERNETES]
        unlinked = (await client.patch(f"/groups/{group['id']}", json={"kubernetes_cluster_id": None})).json()
        assert unlinked["kubernetes_cluster_id"] is None and unlinked["kubernetes_node"] is True
        assert (await client.delete(path)).status_code == 204
        assert (await client.get(path)).status_code == 404

        listed = (await client.get("/kubernetes-clusters")).json()
        assert [item["name"] for item in listed] == ["later"]

    with caplog.at_level(logging.DEBUG):
        api(scenario)
    assert token not in caplog.text and "opaque" not in caplog.text


@requires_db
def test_api_moves_a_group_with_instances_only_when_its_nodes_are_found(monkeypatch):
    async def scenario(client):
        async with get_db() as db:
            target = await make_cluster(db, name="ovks")
            group, instances = await k8s_group(db, 2, name="workers")
        ovirt = FakeOVirt()
        name_vms(ovirt, group, instances)
        fake = FakeKubernetes("ovks")
        fake.missing = {vm_name(group, instances[1])}
        monkeypatch.setattr(main.controller, "ovirt", ovirt)
        monkeypatch.setattr(main.controller, "kubernetes", fake_clusters(clusters={target.id: fake}))
        path = f"/groups/{group.id}"

        refused = await client.patch(path, json={"kubernetes_cluster_id": str(target.id)})
        assert refused.status_code == 409
        assert vm_name(group, instances[1]) in refused.json()["detail"]

        fake.missing = set()
        async with get_db() as db:
            launching = await make_instance(db, group, status="up", provisioned=False)
        busy = await client.patch(path, json={"kubernetes_cluster_id": str(target.id)})
        assert busy.status_code == 409 and "being launched or terminated" in busy.json()["detail"]
        async with get_db() as db:
            await crud.delete_instance(db, str(launching.instance_id))

        moved = await client.patch(path, json={"kubernetes_cluster_id": str(target.id)})
        assert moved.status_code == 200, moved.text
        assert moved.json()["kubernetes_cluster_id"] == str(target.id)

    api(scenario)
