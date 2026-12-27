import asyncio
import math

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from ovirt_autoscaling import config
from ovirt_autoscaling.k8s import (
    SCALE_DOWN_DISABLED_ANNOTATION,
    KubernetesClient,
    KubernetesError,
    parse_quantity,
    pod_requests,
    pv_node_names,
    request_share,
    share_after_removal,
)
from tests.conftest import make_controller


def node(name, cpu="8", memory="16Gi", ready=True, unschedulable=False, annotations=None):
    return {
        "metadata": {"name": name, "annotations": annotations or {}},
        "spec": {"unschedulable": True} if unschedulable else {},
        "status": {
            "allocatable": {"cpu": cpu, "memory": memory},
            "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
        },
    }


def pod(name, cpu="0", memory="0", node_name="n1", phase="Running", daemonset=False, deleting=False):
    meta = {"name": name, "namespace": "ns"}
    if daemonset:
        meta["ownerReferences"] = [{"kind": "DaemonSet", "name": "ds", "controller": True}]
    if deleting:
        meta["deletionTimestamp"] = "2026-11-19T00:00:00Z"
    return {
        "metadata": meta,
        "spec": {"nodeName": node_name, "containers": [{"resources": {"requests": {"cpu": cpu, "memory": memory}}}]},
        "status": {"phase": phase},
    }


def pv(name, node_name, phase="Bound", key="openebs.io/nodename", operator="In"):
    return {
        "metadata": {"name": name},
        "spec": {"nodeAffinity": {"required": {"nodeSelectorTerms": [
            {"matchExpressions": [{"key": key, "operator": operator, "values": [node_name]}]}
        ]}}},
        "status": {"phase": phase},
    }


def test_parse_quantity():
    assert parse_quantity("100m") == pytest.approx(0.1)
    assert parse_quantity("2") == 2
    assert parse_quantity("1.5") == 1.5
    assert parse_quantity("128Mi") == 128 * 2 ** 20
    assert parse_quantity("1Gi") == 2 ** 30
    assert parse_quantity("1G") == 1e9
    assert parse_quantity("500k") == 5e5
    assert parse_quantity("1e3") == 1000
    assert parse_quantity("") == 0
    assert parse_quantity(None) == 0


def test_pod_requests_follow_kubernetes_rules():
    spec = {
        "containers": [
            {"resources": {"requests": {"cpu": "100m", "memory": "100Mi"}}},
            {"resources": {"requests": {"cpu": "200m"}}},
        ],
        "initContainers": [
            {"restartPolicy": "Always", "resources": {"requests": {"cpu": "50m", "memory": "10Mi"}}},
            {"resources": {"requests": {"cpu": "400m", "memory": "50Mi"}}},
        ],
        "overhead": {"cpu": "10m"},
    }
    requests = pod_requests({"spec": spec})
    assert requests["cpu"] == pytest.approx(0.46)
    assert requests["memory"] == 110 * 2 ** 20


def test_request_share_skips_finished_pods():
    usage = {
        "a": (node("a", cpu="4"), [pod("p1", cpu="1"), pod("done", cpu="3", phase="Succeeded")]),
        "b": (node("b", cpu="4"), [pod("p2", cpu="2")]),
    }
    assert request_share(usage, "cpu") == pytest.approx(37.5)
    assert request_share({}, "cpu") is None


def test_share_after_removal_moves_only_evictable_pods():
    usage = {
        "a": (node("a", cpu="4"), [pod("p1", cpu="1"), pod("ds-a", cpu="500m", daemonset=True)]),
        "b": (node("b", cpu="4"), [pod("p2", cpu="1"), pod("ds-b", cpu="500m", daemonset=True)]),
    }
    assert share_after_removal(usage, {"a"}, "cpu") == pytest.approx(62.5)
    assert share_after_removal(usage, set(), "cpu") == pytest.approx(37.5)
    assert math.isinf(share_after_removal(usage, {"a", "b"}, "cpu"))


def test_pv_node_names_only_take_node_keys():
    assert pv_node_names(pv("v1", "n1")) == {"n1"}
    assert pv_node_names(pv("v2", "n2", key="kubernetes.io/hostname")) == {"n2"}
    assert pv_node_names(pv("v3", "zone-a", key="topology.kubernetes.io/zone")) == set()
    assert pv_node_names(pv("v4", "n4", operator="NotIn")) == set()
    assert pv_node_names({"spec": {}}) == set()


class FakeApi:
    def __init__(self):
        self.nodes = {}
        self.pods = []
        self.pvs = []
        self.evict_status = {}
        self.patches = []
        self.evicted = []
        self.deleted = []
        self.tokens = set()

    def app(self):
        app = web.Application()
        app.router.add_get("/api/v1/nodes/{name}", self.get_node)
        app.router.add_patch("/api/v1/nodes/{name}", self.patch_node)
        app.router.add_delete("/api/v1/nodes/{name}", self.delete_node)
        app.router.add_get("/api/v1/pods", self.list_pods)
        app.router.add_get("/api/v1/persistentvolumes", self.list_pvs)
        app.router.add_post("/api/v1/namespaces/{namespace}/pods/{name}/eviction", self.evict)
        return app

    def _seen(self, request):
        self.tokens.add(request.headers.get("Authorization"))

    async def get_node(self, request):
        self._seen(request)
        found = self.nodes.get(request.match_info["name"])
        if found is None:
            return web.json_response({"message": "not found"}, status=404)
        return web.json_response(found)

    async def patch_node(self, request):
        self._seen(request)
        name = request.match_info["name"]
        self.patches.append((name, request.content_type, await request.json()))
        if name not in self.nodes:
            return web.json_response({"message": "not found"}, status=404)
        return web.json_response(self.nodes[name])

    async def delete_node(self, request):
        self._seen(request)
        name = request.match_info["name"]
        self.deleted.append(name)
        if self.nodes.pop(name, None) is None:
            return web.json_response({"message": "not found"}, status=404)
        return web.json_response({})

    async def list_pods(self, request):
        self._seen(request)
        selector = request.query["fieldSelector"]
        node_name = selector.split(",")[0].split("=", 1)[1]
        assert "status.phase!=Succeeded" in selector
        return web.json_response({"items": [p for p in self.pods if p["spec"]["nodeName"] == node_name]})

    async def list_pvs(self, request):
        self._seen(request)
        return web.json_response({"items": self.pvs})

    async def evict(self, request):
        self._seen(request)
        name = request.match_info["name"]
        body = await request.json()
        assert body["kind"] == "Eviction" and body["metadata"]["name"] == name
        self.evicted.append(name)
        status = self.evict_status.get(name, 201)
        return web.json_response({"message": "budget" if status == 429 else ""}, status=status)


def with_api(api, fn):
    async def run():
        server = TestServer(api.app())
        await server.start_server()
        client = KubernetesClient(url=str(server.make_url("")), token="secret-token", ca_data="", timeout=5)
        try:
            return await fn(client)
        finally:
            await client.close()
            await server.close()
    return asyncio.run(run())


def test_drain_step_cordons_and_evicts_what_can_move():
    api = FakeApi()
    api.nodes["n1"] = node("n1")
    api.pods = [
        pod("app-1", node_name="n1"),
        pod("app-2", node_name="n1"),
        pod("ds", node_name="n1", daemonset=True),
        pod("leaving", node_name="n1", deleting=True),
        pod("elsewhere", node_name="n2"),
    ]
    api.evict_status["app-2"] = 429

    remaining = with_api(api, lambda client: client.drain_step("n1"))

    assert remaining == 3
    assert api.patches == [("n1", "application/merge-patch+json", {"spec": {"unschedulable": True}})]
    assert api.evicted == ["app-1", "app-2"]
    assert api.tokens == {"Bearer secret-token"}
    assert with_api(api, lambda client: client.drain_step("gone")) == 0


def test_drain_step_does_not_cordon_twice_and_fails_on_api_errors():
    api = FakeApi()
    api.nodes["n1"] = node("n1", unschedulable=True)
    api.pods = [pod("app", node_name="n1")]
    api.evict_status["app"] = 500

    async def scenario(client):
        with pytest.raises(KubernetesError):
            await client.drain_step("n1")

    with_api(api, scenario)
    assert api.patches == []


def test_protected_nodes():
    api = FakeApi()
    api.nodes = {
        "kept": node("kept", annotations={SCALE_DOWN_DISABLED_ANNOTATION: "true"}),
        "etcd": node("etcd"),
        "released": node("released"),
        "free": node("free"),
    }
    api.pvs = [
        pv("data-etcd-0", "etcd"),
        pv("old", "released", phase="Released"),
        pv("spare", "free", phase="Available"),
        pv("other", "not-in-group"),
    ]

    protected = with_api(api, lambda client: client.protected_nodes(["kept", "etcd", "released", "free", "missing"]))

    assert set(protected) == {"kept", "etcd", "released"}
    assert "data-etcd-0" in protected["etcd"]


def test_request_shares_use_ready_nodes_only():
    api = FakeApi()
    api.nodes = {"n1": node("n1", cpu="4", memory="8Gi"), "n2": node("n2", ready=False)}
    api.pods = [pod("a", cpu="1", memory="2Gi", node_name="n1"), pod("b", cpu="4", node_name="n2")]

    async def scenario(client):
        return (
            await client.request_share(["n1", "n2", "n3"], "cpu_requests"),
            await client.request_share(["n1"], "ram_requests"),
            await client.node_shares(["n1", "n2"], "cpu_requests"),
            await client.request_share(["n2"], "cpu_requests"),
        )

    cpu, ram, shares, none = with_api(api, scenario)
    assert cpu == pytest.approx(25.0)
    assert ram == pytest.approx(25.0)
    assert shares == {"n1": pytest.approx(25.0)}
    assert none is None


def test_delete_and_uncordon_tolerate_missing_nodes():
    api = FakeApi()
    api.nodes["n1"] = node("n1")

    async def scenario(client):
        return (
            await client.delete_node("n1"),
            await client.delete_node("n1"),
            await client.set_unschedulable("n2", False),
        )

    assert with_api(api, scenario) == (True, True, True)
    assert api.deleted == ["n1", "n1"]


def test_client_without_configuration():
    async def scenario():
        client = KubernetesClient(url="", token="", ca_data="")
        assert not client.configured
        with pytest.raises(KubernetesError):
            await client.get_node("n1")
        assert await client.set_unschedulable("n1", True) is False
        assert await client.delete_node("n1") is False
        await client.close()

    asyncio.run(scenario())


def test_node_object_is_deleted_once_it_leaves_ready(monkeypatch):
    monkeypatch.setattr(config, "K8S_NODE_DELETE_INTERVAL", 0)
    controller = make_controller()
    controller.kubernetes.default.ready_polls["n1"] = 2
    controller.kubernetes.default.missing.add("gone")

    asyncio.run(controller._remove_node("[g:n1]", "n1", None))
    asyncio.run(controller._remove_node("[g:gone]", "gone", None))

    assert controller.kubernetes.default.deleted == ["n1"]
    assert controller.kubernetes.default.ready_polls["n1"] == -1


def test_ready_node_is_left_in_place_after_the_timeout(monkeypatch):
    monkeypatch.setattr(config, "K8S_NODE_DELETE_TIMEOUT", 0)
    monkeypatch.setattr(config, "K8S_NODE_DELETE_INTERVAL", 0)
    controller = make_controller()
    controller.kubernetes.default.ready_polls["n1"] = 100

    asyncio.run(controller._remove_node("[g:n1]", "n1", None))

    assert controller.kubernetes.default.deleted == []
