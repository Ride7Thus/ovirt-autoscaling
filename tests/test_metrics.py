import asyncio
from datetime import datetime, timedelta, timezone
from functools import partial
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from ovirt_autoscaling.metrics.service import (
    MetricsAnalyzer,
    PrometheusClient,
    PrometheusSource,
    build_query,
    domain_matcher,
)

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_queries_match_previous_promql():
    assert build_query("cpu", ["web-a1b2c3", "web-d4e5f6"], 5) == (
        'avg(rate(libvirt_domain_vcpu_time_seconds_total{domain=~"(web-a1b2c3|web-d4e5f6)"}[5m])) * 100'
    )
    assert build_query("RAM", ["vm-1"], 3) == (
        'avg(avg_over_time(((libvirt_domain_info_maximum_memory_bytes{domain=~"(vm-1)"} - '
        'libvirt_domain_memory_stats_usable_bytes{domain=~"(vm-1)"}) / '
        'libvirt_domain_info_maximum_memory_bytes{domain=~"(vm-1)"})[3m:15s])) * 100'
    )
    assert build_query("cpu", ["vm-1"], 3, by_domain=True).startswith("avg by (domain)(rate(")
    with pytest.raises(ValueError):
        build_query("disk", ["vm-1"], 3)


def test_domain_matcher_escapes_regex_and_string():
    # '.' must match a dot only: regex escape, then backslash doubled inside the PromQL string
    assert domain_matcher(["vm.lab"]) == 'domain=~"(vm\\\\.lab)"'
    assert domain_matcher(['a"b']) == 'domain=~"(a\\"b)"'


async def with_prometheus(handler, fn):
    app = web.Application()
    app.router.add_get("/api/v1/query", handler)
    server = TestServer(app)
    await server.start_server()
    client = PrometheusClient(url=str(server.make_url("")), timeout=5)
    try:
        return await fn(client)
    finally:
        await client.close()
        await server.close()


def vector(*samples):
    return {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": metric, "value": [1700000000, value]} for metric, value in samples
    ]}}


def test_prometheus_average_and_by_label():
    async def handler(request):
        assert "query" in request.query
        return web.json_response(vector(({"domain": "a"}, "10"), ({"domain": "b"}, "30"), ({"domain": "c"}, "NaN")))

    async def scenario(client):
        assert await client.average("q") == 20.0
        assert await client.by_label("q", "domain") == {"a": 10.0, "b": 30.0}

    asyncio.run(with_prometheus(handler, scenario))


def test_prometheus_retries_server_errors():
    calls = []

    async def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return web.Response(status=503)
        return web.json_response(vector(({}, "42")))

    async def scenario(client):
        assert await client.average("q") == 42.0

    asyncio.run(with_prometheus(handler, scenario))
    assert len(calls) == 2


def test_prometheus_bad_query_and_empty_result_raise():
    async def bad(request):
        return web.json_response({"status": "error", "error": "parse error"}, status=400)

    async def empty(request):
        return web.json_response(vector())

    async def expect_error(client):
        with pytest.raises(ValueError):
            await client.average("q")

    asyncio.run(with_prometheus(bad, expect_error))
    asyncio.run(with_prometheus(empty, expect_error))


class FakePrometheus:
    def __init__(self, value=None, error=None, by_domain=None):
        self.value, self.error, self.by_domain = value, error, by_domain or {}
        self.queries = []

    async def average(self, query):
        self.queries.append(query)
        if self.error:
            raise self.error
        return self.value

    async def by_label(self, query, label):
        if self.error:
            raise self.error
        return self.by_domain


def prometheus_analyzer(prometheus, kubernetes=None):
    """The analyzer with the client of the group's cluster given to every call, as the controller does"""
    analyzer = MetricsAnalyzer(PrometheusSource(prometheus))
    kubernetes = kubernetes or FakeKubernetesShares()
    return SimpleNamespace(analyze=partial(analyzer.analyze, kubernetes=kubernetes),
                           get_instance_loads=partial(analyzer.get_instance_loads, kubernetes=kubernetes))


def rule(metric="cpu", ep=3):
    return SimpleNamespace(metric_name=metric, comparison_operator=">", threshold=70, evaluation_period=ep)


def instance(iid, minutes_ago):
    return SimpleNamespace(instance_id=iid, provisioned_at=NOW - timedelta(minutes=minutes_ago))


def test_analyze_returns_none_when_prometheus_fails():
    analyzer = prometheus_analyzer(FakePrometheus(error=ConnectionError("down")))
    result = asyncio.run(analyzer.analyze("g", [rule()], [instance("i1", 60)], {"i1": "vm-1"}, NOW))
    assert result[0].value is None and not result[0].triggered


def test_analyze_uses_only_mature_instances():
    prometheus = FakePrometheus(value=80.0)
    analyzer = prometheus_analyzer(prometheus)
    instances = [instance("old", 60), instance("fresh", 2)]
    result = asyncio.run(analyzer.analyze("g", [rule(ep=3)], instances, {"old": "vm-old", "fresh": "vm-fresh"}, NOW))
    assert result[0].value == 80.0 and result[0].triggered
    assert "vm-old" in prometheus.queries[0] and "vm-fresh" not in prometheus.queries[0]


def test_analyze_without_mature_instances_or_names_has_no_data():
    analyzer = prometheus_analyzer(FakePrometheus(value=1.0))
    assert asyncio.run(analyzer.analyze("g", [rule()], [instance("i1", 1)], {"i1": "vm"}, NOW))[0].value is None
    assert asyncio.run(analyzer.analyze("g", [rule()], [instance("i1", 60)], {}, NOW))[0].value is None


def test_instance_loads_single_query_with_safe_default():
    analyzer = prometheus_analyzer(FakePrometheus(by_domain={"vm-1": 12.5}))
    loads = asyncio.run(analyzer.get_instance_loads("g", {"i1": "vm-1", "i2": "vm-2"}, "cpu"))
    assert loads == {"i1": 12.5, "i2": 100.0}

    analyzer = prometheus_analyzer(FakePrometheus(error=ConnectionError("down")))
    assert asyncio.run(analyzer.get_instance_loads("g", {"i1": "vm-1"}, "cpu")) == {"i1": 100.0}


class FakeKubernetesShares:
    def __init__(self, share=None, shares=None, error=None):
        self.share = share
        self.shares = shares or {}
        self.error = error
        self.calls = []

    async def request_share(self, names, metric_name):
        self.calls.append((sorted(names), metric_name))
        if self.error:
            raise self.error
        return self.share

    async def node_shares(self, names, metric_name):
        if self.error:
            raise self.error
        return self.shares

    async def close(self):
        pass


def test_request_rules_use_all_provisioned_nodes():
    kubernetes = FakeKubernetesShares(share=85.0)
    analyzer = prometheus_analyzer(FakePrometheus(value=1.0), kubernetes)
    instances = [instance("old", 60), instance("fresh", 1)]
    result = asyncio.run(analyzer.analyze(
        "g", [rule("cpu_requests", ep=3)], instances, {"old": "node-old", "fresh": "node-fresh"}, NOW
    ))
    assert result[0].value == 85.0 and result[0].triggered
    assert kubernetes.calls == [(["node-fresh", "node-old"], "cpu_requests")]


def test_request_rules_without_nodes_or_api_have_no_data():
    for kubernetes in (FakeKubernetesShares(share=None), FakeKubernetesShares(error=ConnectionError("down"))):
        analyzer = prometheus_analyzer(FakePrometheus(value=1.0), kubernetes)
        result = asyncio.run(analyzer.analyze("g", [rule("ram_requests")], [instance("i1", 60)], {"i1": "n1"}, NOW))
        assert result[0].value is None


def test_node_loads_from_requests():
    analyzer = prometheus_analyzer(FakePrometheus(), FakeKubernetesShares(shares={"n1": 30.0}))
    loads = asyncio.run(analyzer.get_instance_loads("g", {"i1": "n1", "i2": "n2"}, "cpu_requests"))
    assert loads == {"i1": 30.0, "i2": 100.0}

    analyzer = prometheus_analyzer(FakePrometheus(), FakeKubernetesShares(error=ConnectionError("down")))
    assert asyncio.run(analyzer.get_instance_loads("g", {"i1": "n1"}, "ram_requests")) == {"i1": 100.0}
