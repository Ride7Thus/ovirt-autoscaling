import asyncio

from aiohttp import web
from aiohttp.test_utils import TestServer

from job_checker import OFFLINE_MESSAGE, JobChecker, parse_gitlab_running_jobs

HOST = "lon2-jenkins-agents-autoscaling-abc123"


def node(name, busy=0, idle=1, temporarily_offline=False, reason=""):
    return {
        "displayName": name,
        "offline": temporarily_offline,
        "temporarilyOffline": temporarily_offline,
        "offlineCauseReason": reason,
        "executors": [{"currentExecutable": {"_class": "build"}}] * busy + [{"currentExecutable": None}] * idle,
    }


class FakeJenkins:
    def __init__(self, nodes):
        self.nodes = {n["displayName"]: n for n in nodes}
        self.toggled = []

    def app(self):
        app = web.Application()
        app.router.add_get("/computer/api/json", self.list_nodes)
        app.router.add_post("/computer/{name}/toggleOffline", self.toggle)
        return app

    async def list_nodes(self, request):
        assert "temporarilyOffline" in request.query["tree"]
        return web.json_response({"computer": list(self.nodes.values())})

    async def toggle(self, request):
        name = request.match_info["name"]
        form = await request.post()
        self.toggled.append(name)
        n = self.nodes[name]
        n["temporarilyOffline"] = n["offline"] = not n["temporarilyOffline"]
        n["offlineCauseReason"] = form.get("offlineMessage", "") if n["temporarilyOffline"] else ""
        return web.Response(text="ok")


async def with_jenkins(fake, fn):
    server = TestServer(fake.app())
    await server.start_server()
    checker = JobChecker()
    checker.jenkins_url = str(server.make_url(""))
    checker.jenkins_user, checker.jenkins_token = "user", "token"
    checker._jenkins_cache_ttl = 0
    try:
        return await fn(checker)
    finally:
        await checker.close()
        await server.close()


def test_drained_agents_with_running_builds_are_busy():
    """Regression: offline (drained) agents used to be skipped, so their running builds counted as 0"""
    fake = FakeJenkins([
        node(f"{HOST}-1", busy=1, temporarily_offline=True, reason=OFFLINE_MESSAGE),
        node(f"{HOST}-2", busy=0, temporarily_offline=True, reason=OFFLINE_MESSAGE),
        node("other-host-1", busy=3),
    ])

    async def scenario(checker):
        assert await checker.get_active_jobs("i1", HOST) == (1, "jenkins")

    asyncio.run(with_jenkins(fake, scenario))


def test_disable_toggles_only_online_agents():
    fake = FakeJenkins([
        node(f"{HOST}-1"),
        node(f"{HOST}-2", temporarily_offline=True, reason=OFFLINE_MESSAGE),
        node("other-host-1"),
    ])

    async def scenario(checker):
        assert await checker.disable_jenkins_agents(HOST)

    asyncio.run(with_jenkins(fake, scenario))
    assert fake.toggled == [f"{HOST}-1"]
    assert all(fake.nodes[f"{HOST}-{i}"]["temporarilyOffline"] for i in (1, 2))
    assert not fake.nodes["other-host-1"]["temporarilyOffline"]


def test_enable_restores_only_agents_disabled_by_autoscaler():
    fake = FakeJenkins([
        node(f"{HOST}-1", temporarily_offline=True, reason=OFFLINE_MESSAGE),
        node(f"{HOST}-2", temporarily_offline=True, reason="maintenance by admin"),
        node(f"{HOST}-3"),
    ])

    async def scenario(checker):
        assert await checker.enable_jenkins_agents(HOST)

    asyncio.run(with_jenkins(fake, scenario))
    assert fake.toggled == [f"{HOST}-1"]
    assert fake.nodes[f"{HOST}-2"]["temporarilyOffline"]


def test_disable_reports_failure_when_jenkins_unreachable():
    async def scenario():
        checker = JobChecker()
        checker.jenkins_url = "http://127.0.0.1:9"
        checker.jenkins_user, checker.jenkins_token = "user", "token"
        try:
            assert await checker.disable_jenkins_agents(HOST) is False
            # nothing to disable on non-Jenkins workers
            assert await checker.disable_jenkins_agents("lon2-tvbs-runner-abc123") is True
        finally:
            await checker.close()

    asyncio.run(scenario())


def test_gitlab_runner_jobs():
    metrics = "\n".join([
        "# HELP gitlab_runner_jobs The number of running builds",
        'gitlab_runner_jobs{runner="a",state="running",stage="build"} 2',
        'gitlab_runner_jobs{runner="b",state="running",stage="test"} 1',
        'gitlab_runner_jobs{runner="a",state="finished"} 7',
    ])
    assert parse_gitlab_running_jobs(metrics) == 3

    async def handler(request):
        return web.Response(text=metrics)

    async def scenario():
        app = web.Application()
        app.router.add_get("/metrics", handler)
        server = TestServer(app)
        await server.start_server()
        checker = JobChecker()
        checker.gitlab_metrics_port = server.port
        try:
            assert await checker.get_active_jobs("i1", "lon2-tvbs-runner-abc123", "127.0.0.1") == (3, "gitlab")
        finally:
            await checker.close()
            await server.close()

    asyncio.run(scenario())


def test_generic_workers_have_no_jobs():
    assert asyncio.run(JobChecker().get_active_jobs("i1", "nyc-dynamic-webcharts-abc123")) == (0, "generic")
