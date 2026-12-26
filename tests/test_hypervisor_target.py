"""hypervisor/target.py: the service of ovirt-ovn-metadata-agent-autoscaling on the hypervisors.

Against a mock engine SSO and ovirt-autoscaling API on http.server, on real unix sockets, and
(when ../ovirt-ovn-metadata-agent is there) with the agent's own vendor data targets and EC2
meta-data providers."""
import collections
import email
import http.client
import http.server
import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
HV = ROOT / "hypervisor"
AGENT = ROOT.parent / "ovirt-ovn-metadata-agent"
VM = "6a1d3c2e-0b8f-4f43-9d55-0d9c1f6b7a10"
OTHER = "0f7c1b2a-5d3e-4c8f-8a9b-1e2d3c4b5a69"

spec = importlib.util.spec_from_file_location("asg_target", HV / "target.py")
target = importlib.util.module_from_spec(spec)
spec.loader.exec_module(target)

TREE = {
    "autoscaling": {"group-name": "web", "target-lifecycle-state": "Terminated"},
    "tags": {"role": "frontend", "aws:autoscaling:groupName": "web"},
    "lifecycle": {"api-url": "https://engine.test/ovirt-autoscaling-api", "vm-id": VM, "instance-token": "secret",
                  "actions": []},
    "spot": {"instance-action": {"action": "terminate", "time": "2026-12-25T10:02:00Z"},
             "termination-time": "2026-12-25T10:02:00Z"},
    "events": {"recommendations": {"rebalance": {"noticeTime": "2026-12-25T09:58:00Z"}}},
    "cloud-init": "#cloud-config\n{\"runcmd\": [\"true\"]}",
}


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class Engine(http.server.ThreadingHTTPServer):
    """The engine SSO and the API of ovirt-autoscaling: trees by VM; status overrides the answers"""

    def __init__(self):
        super().__init__(("127.0.0.1", 0), EngineHandler)
        self.trees = {VM: TREE}
        self.status = None
        self.tokens = 0
        self.valid = set()
        self.requests = []
        threading.Thread(target=self.serve_forever, daemon=True).start()

    @property
    def url(self):
        return "http://127.0.0.1:%d" % self.server_address[1]


class EngineHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        s = self.server
        form = self.rfile.read(int(self.headers["Content-Length"])).decode()
        s.requests.append(("POST", self.path, form))
        if self.path != "/ovirt-engine/sso/oauth/token" or "password=pw" not in form:
            return self._send(401, {"error": "access_denied"})
        s.tokens += 1
        token = "t%d" % s.tokens
        s.valid.add(token)
        self._send(200, {"access_token": token, "exp": str(int((time.time() + 3600) * 1000))})

    def do_GET(self):
        s = self.server
        s.requests.append(("GET", self.path, self.headers.get("Authorization")))
        if s.status:
            return self._send(s.status, {"detail": "down"})
        if self.headers.get("Authorization", "")[7:] not in s.valid:
            return self._send(401, {"detail": "token"})
        prefix, vm = "/ovirt-autoscaling-api/v2/instances/", self.path.split("/")[-2]
        if not self.path.startswith(prefix) or vm not in s.trees:
            return self._send(404, {"detail": "not an instance"})
        self._send(200, s.trees[vm])


@pytest.fixture
def engine():
    server = Engine()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def sock_dir():
    """A directory short enough for unix socket paths"""
    path = tempfile.mkdtemp(prefix="asg-", dir="/tmp" if os.path.isdir("/tmp") else None)
    yield Path(path)
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def confs(tmp_path, engine):
    agent = tmp_path / "agent" / "ovirt-ovn-metadata-agent.conf"
    (agent.parent / "conf.d").mkdir(parents=True)
    agent.write_text("[ENGINE]\nurl=https://wrong.test/ovirt-engine\nuser=agent@internal\n"
                     f"password-file={tmp_path / 'secret'}\n[METADATA]\ninstance-id-mode=vm-id\n")
    (agent.parent / "conf.d" / "10-engine.conf").write_text(f"[ENGINE]\nurl={engine.url}/ovirt-engine\n")
    (tmp_path / "secret").write_text("pw\n")
    own = tmp_path / "target.conf"
    own.write_text("[TARGET]\ncache-ttl=5\n")
    return own, agent


def settings(confs, **target_options):
    own, agent = confs
    if target_options:
        own.write_text("[TARGET]\n" + "".join("%s=%s\n" % (k.replace("_", "-"), v)
                                              for k, v in target_options.items()))
    return target.load_settings(str(own), str(agent))


def test_settings_come_from_the_agent_unless_target_conf_names_others(confs, engine, tmp_path):
    s = settings(confs)
    assert (s.engine_url, s.user, s.password_file) == (engine.url + "/ovirt-engine", "agent@internal",
                                                       str(tmp_path / "secret"))
    assert s.url == engine.url + "/ovirt-autoscaling-api"
    assert (s.ca_file, s.cache_ttl, s.negative_ttl, s.stale_ttl) == ("/etc/pki/vdsm/certs/cacert.pem", 5, 60, 600)

    own, agent = confs
    own.write_text("[TARGET]\nurl=https://asg.test/api/\nca-file=/etc/asg-ca.pem\n[ENGINE]\nuser=asg@internal\n")
    s = target.load_settings(str(own), str(agent))
    assert (s.url, s.ca_file, s.user) == ("https://asg.test/api", "/etc/asg-ca.pem", "asg@internal")

    with pytest.raises(ValueError):
        target.load_settings(str(tmp_path / "none.conf"), str(tmp_path / "none" / "agent.conf"))


def test_the_tree_and_its_ec2_branches(engine, confs):
    s = settings(confs)
    backend = target.Backend(s, target.Sso(s))
    assert backend.metadata(VM) == (200, TREE)
    assert backend.metadata(OTHER) == (404, None)
    assert engine.tokens == 1  # one login for both

    engine.valid.clear()  # the SSO session ended: logged in again
    assert backend.metadata(VM) == (200, TREE) and engine.tokens == 2
    login = [r for r in engine.requests if r[0] == "POST"][0][2]
    assert "grant_type=password" in login and "scope=ovirt-app-api" in login and "username=agent%40internal" in login

    assert target.ec2_branches(TREE) == {
        "autoscaling": {"target-lifecycle-state": "Terminated"},
        "spot": {"instance-action": '{"action":"terminate","time":"2026-12-25T10:02:00Z"}',
                 "termination-time": "2026-12-25T10:02:00Z"},
        "events": {"recommendations": {"rebalance": '{"noticeTime":"2026-12-25T09:58:00Z"}'}},
        "tags": {"role": "frontend", "aws:autoscaling:groupName": "web"},
    }
    quiet = {"autoscaling": {"group-name": "web", "target-lifecycle-state": "InService"}, "tags": {}}
    assert target.ec2_branches(quiet) == {"autoscaling": {"target-lifecycle-state": "InService"}}


def test_a_wrong_password_is_a_backend_error(engine, confs, tmp_path):
    (tmp_path / "secret").write_text("nope\n")
    s = settings(confs)
    with pytest.raises(target.BackendError, match="refused the account agent@internal"):
        target.Backend(s, target.Sso(s)).metadata(VM)


def test_cache_negative_cache_stale_and_503(confs, caplog):
    s = settings(confs)
    answers = {VM: (200, TREE), OTHER: (404, None)}
    calls = []

    def fetch(vm):
        calls.append(vm)
        answer = answers[vm]
        if isinstance(answer, Exception):
            raise answer
        return answer

    clock = Clock()
    cache = target.Cache(s, fetch, clock)
    assert cache.get(VM) == (200, TREE) and cache.get(VM) == (200, TREE) and calls == [VM]
    clock.now += 5
    assert cache.get(VM) == (200, TREE) and calls == [VM, VM]

    assert cache.get(OTHER) == (404, None)
    clock.now += 59
    assert cache.get(OTHER) == (404, None) and calls.count(OTHER) == 1
    clock.now += 1
    cache.get(OTHER)
    assert calls.count(OTHER) == 2

    # ovirt-autoscaling fails: the last answer for stale-ttl, then 503
    answers[VM] = target.BackendError("connection refused")
    fetched = clock.now - 60  # the last answer of VM
    assert cache.get(VM) == (200, TREE)
    assert "answer of 60 s ago is served" in caplog.text and "secret" not in caplog.text
    clock.now = fetched + 600
    assert cache.get(VM) == (200, TREE)
    clock.now += 5
    assert cache.get(VM) == (503, None)
    answers[VM] = (500, None)
    clock.now += 5
    assert cache.get(VM) == (503, None)

    # a VM that never answered
    answers["x"] = target.BackendError("timed out")
    assert cache.get("x") == (503, None)

    clock.now += 700
    cache.prune()
    assert cache._entries == {}


def post(path, body, method="POST", url="/"):
    class Connection(http.client.HTTPConnection):
        def connect(self):
            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.sock.settimeout(5)
            self.sock.connect(str(path))

    conn = Connection("localhost", timeout=5)
    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    conn.request(method, url, body=data, headers={"Content-Type": "application/json"})
    response = conn.getresponse()
    status, answer = response.status, response.read()
    conn.close()
    return status, json.loads(answer) if answer else None


@pytest.fixture
def servers(engine, confs, sock_dir):
    s = settings(confs)
    cache = target.Cache(s, target.Backend(s, target.Sso(s)).metadata)
    started = []
    for name in ("vendordata.sock", "ec2.sock"):
        server = target.Server(target.kind_of(name), cache, path=str(sock_dir / name))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        started.append(server)
    yield sock_dir
    for server in started:
        server.shutdown()
        server.server_close()


def test_the_sockets_answer_the_agent(servers, engine):
    body = {"vm-id": VM, "instance-id": VM, "hostname": "web-1", "project-id": None, "image-id": None, "metadata": {}}
    assert post(servers / "vendordata.sock", body) == (200, TREE)
    status, branches = post(servers / "ec2.sock", body)
    assert status == 200 and branches["autoscaling"] == {"target-lifecycle-state": "Terminated"}
    assert "lifecycle" not in branches and "cloud-init" not in branches

    assert post(servers / "vendordata.sock", dict(body, **{"vm-id": OTHER}))[0] == 404
    assert post(servers / "vendordata.sock", {"instance-id": VM})[0] == 400
    assert post(servers / "vendordata.sock", dict(body, **{"vm-id": "../../groups"}))[0] == 400
    assert post(servers / "vendordata.sock", b"{not json")[0] == 400
    assert post(servers / "vendordata.sock", body, url="/v2")[0] == 404
    assert post(servers / "vendordata.sock", body, method="GET")[0] == 405
    assert post(servers / "vendordata.sock", body, method="PUT")[0] == 405
    assert post(servers / "vendordata.sock", dict(body, metadata={"x": "y" * 5000}))[0] == 413

    engine.status = 502
    assert post(servers / "ec2.sock", dict(body, **{"vm-id": "1b4ad0b6-3a3c-4d0e-9f5d-2f7d5c1e8a90"}))[0] == 503


def test_main_serves_given_sockets_until_terminated(confs, sock_dir):
    own, agent = confs
    path = sock_dir / "vendordata.sock"
    process = subprocess.Popen([sys.executable, "-I", str(HV / "target.py"), "--config", str(own),
                                "--agent-config", str(agent), "--listen", str(path)],
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        for _ in range(100):
            if path.exists():
                break
            time.sleep(0.05)
        assert post(path, {"vm-id": VM})[0] == 200
    finally:
        process.terminate()
        output = process.communicate(timeout=10)[0]
    assert process.returncode == 0, output
    assert "Serving vendordata" in output and "t1" not in output

    result = subprocess.run([sys.executable, "-I", str(HV / "target.py"), "--config", str(own),
                             "--agent-config", str(agent)], capture_output=True, text=True, env={})
    assert result.returncode == 1 and "No socket" in result.stderr


@pytest.fixture
def agent_modules(monkeypatch):
    if not (AGENT / "ovirt_ovn_metadata_agent" / "metadata" / "ec2_providers.py").exists():
        pytest.skip("no ../ovirt-ovn-metadata-agent with EC2 meta-data providers")
    monkeypatch.syspath_prepend(str(AGENT))
    from ovirt_ovn_metadata_agent import vendordata
    from ovirt_ovn_metadata_agent.metadata import ec2_providers
    from ovirt_ovn_metadata_agent.vendordata import dynamic

    return vendordata, dynamic, ec2_providers


def package_file(directory, name, sock_dir, tmp_path):
    """The drop-in file of the package, pointed at the test socket"""
    text = (HV / directory / name).read_text().replace("/run/ovirt-ovn-metadata-agent-autoscaling", str(sock_dir))
    dropins = tmp_path / directory
    dropins.mkdir(exist_ok=True)
    (dropins / name).write_text(text)
    (dropins / name).chmod(0o644)
    return dropins


def test_the_agent_reads_the_package_files(agent_modules, servers, tmp_path):
    vendordata, dynamic, ec2_providers = agent_modules
    md = {"uuid": VM, "hostname": "web-1", "meta": {}}

    targets = dynamic.DynamicVendorData((), directories=[str(package_file("vendor-targets.d", "autoscaling.conf",
                                                                          servers, tmp_path))])
    answers = targets.load(VM, md, None)
    assert answers == {"autoscaling": TREE}
    [part] = vendordata.named_parts("autoscaling", answers["autoscaling"]["cloud-init"])
    message = email.message_from_string(part)
    assert message.get_filename() == "autoscaling-1" and message.get_payload().startswith("#cloud-config\n")
    assert targets.load(OTHER, dict(md, uuid=OTHER), None) == {}

    providers = ec2_providers.Ec2Providers([str(package_file("ec2-meta.d", "autoscaling.conf", servers, tmp_path))])
    [provider] = providers.providers()
    assert provider.paths and provider.tags
    View = collections.namedtuple("View", "vm_id meta_data vm")
    tree = providers.apply({"instance-id": VM, "tags": {"instance": {"role": "vm"}}}, [], View(VM, md, None), True)
    assert tree["autoscaling"] == {"target-lifecycle-state": "Terminated"}
    assert json.loads(tree["spot"]["instance-action"]) == TREE["spot"]["instance-action"]
    assert tree["spot"]["termination-time"] == "2026-12-25T10:02:00Z"
    assert json.loads(tree["events"]["recommendations"]["rebalance"]) == {"noticeTime": "2026-12-25T09:58:00Z"}
    # aws: keys of the provider win, the VM's own keep theirs
    assert tree["tags"]["instance"] == {"role": "vm", "aws:autoscaling:groupName": "web"}

    plain = providers.apply({"instance-id": OTHER, "tags": {"instance": {}}}, [], View(OTHER, md, None), True)
    assert plain == {"instance-id": OTHER, "tags": {"instance": {}}}


def test_python36_syntax():
    """The hypervisors and the guests may have python 3.6: no syntax of later versions"""
    import ast

    for path in (HV / "target.py", ROOT / "ovirt_autoscaling" / "guest" / "ovirt_asg_helper.py"):
        tree = ast.parse(path.read_text(), feature_version=(3, 6))
        assert not any(isinstance(node, ast.NamedExpr) for node in ast.walk(tree)), path
