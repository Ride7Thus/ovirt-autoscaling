import asyncio
import contextlib
import http.server
import json
import re
import threading

import jenkins
import pytest

import config
import jenkins_monitor
import jenkins_trigger


def build(number, vm_name, vm_ip="10.0.0.1", building=False, result="SUCCESS"):
    return {
        "number": number,
        "building": building,
        "result": result,
        "actions": [
            {"_class": "hudson.model.CauseAction", "causes": []},
            {"_class": "hudson.model.ParametersAction", "parameters": [
                {"name": "VM_NAMES", "value": vm_name},
                {"name": "VM_IPS", "value": vm_ip},
                {"name": "ROLE", "value": "tvbs-runner"},
            ]},
        ],
    }


class FakeServer:
    def __init__(self, builds):
        self.builds = {b["number"]: b for b in builds}

    def get_job_info(self, name):
        return {"lastBuild": {"number": max(self.builds)} if self.builds else None}

    def get_build_info(self, name, number):
        if number not in self.builds:
            raise jenkins.NotFoundException()
        return self.builds[number]


def test_build_params():
    assert jenkins_trigger.build_params(build(1, "vm-a"))["VM_NAMES"] == "vm-a"
    assert jenkins_trigger.build_params({"actions": [{}, None]}) == {}


def test_find_build_matches_parameters_not_last_build(monkeypatch):
    server = FakeServer([build(10, "vm-a"), build(11, "vm-b"), build(13, "vm-c")])
    monkeypatch.setattr(jenkins_trigger, "_server", lambda: server)

    assert jenkins_trigger.find_build("vm-b", "10.0.0.1")["number"] == 11
    assert jenkins_trigger.find_build("vm-b", "10.9.9.9") is None
    assert jenkins_trigger.find_build("vm-a", "10.0.0.1", depth=2) is None


@pytest.fixture
def fast_polling(monkeypatch):
    monkeypatch.setattr(jenkins_monitor, "QUEUE_POLL_INTERVAL", 0)
    monkeypatch.setattr(jenkins_monitor, "BUILD_POLL_INTERVAL", 0)
    monkeypatch.setattr(jenkins_monitor, "BUILD_LOOKUP_INTERVAL", 0)


def test_lost_queue_item_resolved_by_parameters(monkeypatch, fast_polling):
    """When the queue item is gone the build is found by VM_NAMES/VM_IPS, never via lastBuild"""
    monkeypatch.setattr(jenkins_trigger, "queue_build", lambda *a: 77)
    monkeypatch.setattr(jenkins_trigger, "get_queue_item", lambda number: None)
    monkeypatch.setattr(jenkins_trigger, "find_build", lambda name, ip: build(5, name, ip))
    infos = iter([build(5, "vm-a", building=True), build(5, "vm-a", result="SUCCESS")])
    monkeypatch.setattr(jenkins_trigger, "get_build_info", lambda number: next(infos))

    assert asyncio.run(jenkins_monitor.run_provisioning("vm-a", "10.0.0.1", "role"))


def test_failed_build(monkeypatch, fast_polling):
    monkeypatch.setattr(jenkins_trigger, "queue_build", lambda *a: 1)
    monkeypatch.setattr(jenkins_trigger, "get_queue_item", lambda number: {"executable": {"number": 9}})
    monkeypatch.setattr(jenkins_trigger, "get_build_info", lambda number: build(9, "vm-a", result="FAILURE"))

    assert not asyncio.run(jenkins_monitor.run_provisioning("vm-a", "10.0.0.1", "role"))


def test_resume_waits_for_running_build_instead_of_starting_new_one(monkeypatch, fast_polling):
    def no_new_build(*a):
        raise AssertionError("must not queue a new build")

    monkeypatch.setattr(jenkins_trigger, "queue_build", no_new_build)
    monkeypatch.setattr(jenkins_trigger, "find_build", lambda name, ip: build(3, name, ip, building=True))
    monkeypatch.setattr(jenkins_trigger, "get_build_info", lambda number: build(3, "vm-a"))

    assert asyncio.run(jenkins_monitor.run_provisioning("vm-a", "10.0.0.1", "role", resume=True))


def test_resume_accepts_finished_successful_build(monkeypatch):
    monkeypatch.setattr(jenkins_trigger, "find_build", lambda name, ip: build(3, name, ip))
    monkeypatch.setattr(jenkins_trigger, "queue_build", lambda *a: pytest.fail("must not queue"))

    assert asyncio.run(jenkins_monitor.run_provisioning("vm-a", "10.0.0.1", "role", resume=True))


def test_cancel_stops_provisioning_without_marking_failed(monkeypatch):
    async def never_finishes(*args, **kwargs):
        await asyncio.sleep(3600)

    async def exists(vm_id):
        return True

    monkeypatch.setattr(jenkins_monitor, "run_provisioning", never_finishes)
    monkeypatch.setattr(jenkins_monitor, "instance_exists", exists)

    async def scenario():
        monitor = jenkins_monitor.JenkinsMonitor()
        monitor.start_monitoring("vm-1", "vm-a", "10.0.0.1", "role")
        task = monitor.active_jobs["vm-1"]
        await asyncio.sleep(0)
        monitor.cancel("vm-1")
        monitor.cancel("unknown")
        await asyncio.gather(task, return_exceptions=True)
        return task.cancelled(), monitor.is_monitoring("vm-1")

    assert asyncio.run(scenario()) == (True, False)


def test_monitor_stops_retrying_once_the_instance_is_gone(monkeypatch):
    attempts = []
    db_writes = []

    async def failed_build(vm_name, vm_ip, role, resume=False):
        attempts.append(vm_name)
        return False

    async def exists(vm_id):
        return not attempts

    @contextlib.asynccontextmanager
    async def no_db():
        db_writes.append(True)
        yield None

    monkeypatch.setattr(jenkins_monitor, "run_provisioning", failed_build)
    monkeypatch.setattr(jenkins_monitor, "instance_exists", exists)
    monkeypatch.setattr(jenkins_monitor, "get_db", no_db)

    async def scenario():
        monitor = jenkins_monitor.JenkinsMonitor()
        monitor.retry_delay = 0
        monitor.start_monitoring("vm-1", "vm-a", "10.0.0.1", "role")
        await monitor.active_jobs["vm-1"]
        return monitor.is_monitoring("vm-1")

    assert asyncio.run(scenario()) is False
    assert attempts == ["vm-a"]
    assert db_writes == []


def test_queue_cancelled(monkeypatch, fast_polling):
    monkeypatch.setattr(jenkins_trigger, "queue_build", lambda *a: 1)
    monkeypatch.setattr(jenkins_trigger, "get_queue_item", lambda number: {"cancelled": True})

    assert not asyncio.run(jenkins_monitor.run_provisioning("vm-a", "10.0.0.1", "role"))


class FakeJenkinsHandler(http.server.BaseHTTPRequestHandler):
    """Real HTTP endpoints, so the real python-jenkins error handling is exercised"""
    job = "/job/staging/job/ovirt-autoscaling/job/vm-rollup"
    builds: dict = {}

    def do_GET(self):
        path = self.path.split("?")[0]
        number = re.fullmatch(rf"{self.job}/(\d+)/api/json", path)
        if path == f"{self.job}/api/json":
            body = {"name": "vm-rollup", "lastBuild": {"number": max(self.builds)}}
        elif number and int(number.group(1)) in self.builds:
            body = self.builds[int(number.group(1))]
        else:  # unknown queue items, discarded builds, crumb issuer
            self.send_response(404)
            self.end_headers()
            return
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


@pytest.fixture
def fake_jenkins(monkeypatch):
    FakeJenkinsHandler.builds = {10: build(10, "vm-a"), 12: build(12, "vm-b")}  # 11 was discarded
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeJenkinsHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(config, "JENKINS_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(config, "JOB_NAME", "staging/ovirt-autoscaling/vm-rollup")
    yield
    server.shutdown()


def test_python_jenkins_404s_are_handled(fake_jenkins):
    """python-jenkins reports these 404s as JenkinsException('... does not exist')"""
    assert jenkins_trigger.get_queue_item(77) is None
    assert jenkins_trigger.find_build("vm-a", "10.0.0.1")["number"] == 10  # skips discarded build 11
    assert jenkins_trigger.find_build("vm-c", "10.0.0.1") is None
