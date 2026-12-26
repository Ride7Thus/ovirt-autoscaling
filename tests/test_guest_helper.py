"""The lifecycle helper in the guest (ovirt_autoscaling/guest/ovirt_asg_helper.py) on saved trees"""
import json
import os
import stat

import pytest

from ovirt_autoscaling.guest import ovirt_asg_helper as helper

API = "https://engine.test/ovirt-autoscaling-api"
VM = "00000000-0000-0000-0000-000000000001"
TERMINATING = "autoscaling:EC2_INSTANCE_TERMINATING"
LAUNCHING = "autoscaling:EC2_INSTANCE_LAUNCHING"


def tree(state="InService", spot=None, rebalance=None, actions=()):
    t = {
        "autoscaling": {"group-name": "web", "target-lifecycle-state": state},
        "tags": {"aws:autoscaling:groupName": "web"},
        "lifecycle": {"api-url": API, "vm-id": VM, "instance-token": "tok",
                      "complete-url": f"{API}/v2/instances/{VM}/complete-lifecycle-action",
                      "actions": [{"id": f"a-{hook}", "lifecycle-hook-name": hook, "lifecycle-transition": transition,
                                   "expires-at": "2026-12-25T11:00:00Z", "for-instance": mine}
                                  for hook, transition, mine in actions]},
    }
    if spot:
        t["spot"] = {"instance-action": {"action": "terminate", "time": spot}, "termination-time": spot}
    if rebalance:
        t["events"] = {"recommendations": {"rebalance": {"noticeTime": rebalance}}}
    return t


class Http:
    """Answers by URL; remembers the calls"""

    def __init__(self, answers=None, status=200):
        self.answers = answers or {}
        self.status = status
        self.calls = []

    def __call__(self, method, url, headers=None, body=None, ca_file=None):
        self.calls.append((method, url, headers, body))
        if url in self.answers:
            status, value = self.answers[url]
            return status, json.dumps(value).encode()
        return self.status, b"{}"


@pytest.fixture
def cfg(tmp_path):
    path = tmp_path / "helper.conf"
    path.write_text(f"[helper]\napi-url = {API}\nvm-id = {VM}\ninstance-token = tok\n")
    return helper.load_config(str(path))


@pytest.fixture
def hooks(tmp_path):
    """hooks.d with a script per event that records its environment; fail: the terminating one fails"""
    root = tmp_path / "hooks.d"
    out = tmp_path / "out"
    out.mkdir()
    for event in ("launching", "termination-warning", "rebalance", "terminating"):
        (root / event).mkdir(parents=True)
        script = root / event / "10-record"
        script.write_text(f"#!/bin/sh\nenv | grep ^ASG_ | sort > {out}/{event}.$$\n"
                          f"[ -e {out}/fail-{event} ] && exit 3\nexit 0\n")
        script.chmod(0o755)
        (root / event / "README").write_text("not executable: skipped\n")
    return root, out


def runs(out, event):
    return sorted(p for p in os.listdir(out) if p.startswith(event + "."))


def env_of(out, event):
    [name] = runs(out, event)
    return dict(line.split("=", 1) for line in (out / name).read_text().splitlines())


def test_config_defaults_and_fetch_sources(tmp_path):
    cfg = helper.load_config(str(tmp_path / "missing.conf"))
    assert (cfg["source"], cfg["complete"]) == ("imds", True)
    imds = cfg["imds-url"]
    assert imds == "http://169.254.169.254/openstack/latest/vendor_data2.json"
    t = tree()
    assert helper.fetch(cfg, Http({imds: (200, {"static": {}, "autoscaling": t})})) == t
    # no metadata service and no instance token: nothing
    assert helper.fetch(cfg, Http(status=0)) is None

    cfg.update({"api-url": API, "vm-id": VM, "instance-token": "tok"})
    api = f"{API}/v2/instances/{VM}/metadata"
    http = Http({imds: (200, {"static": {}}), api: (200, t)})
    assert helper.fetch(cfg, http) == t
    assert http.calls[-1] == ("GET", api, {"X-Auth-Token": "tok"}, None)
    cfg["source"] = "api"
    http = Http({api: (200, t)})
    assert helper.fetch(cfg, http) == t and len(http.calls) == 1


def test_run_files_follow_the_tree(tmp_path):
    run = tmp_path / "run"
    helper.write_run(str(run), tree("Terminated", spot="2026-12-25T10:02:00Z", rebalance="2026-12-25T09:58:00Z"))
    assert (run / "target-lifecycle-state").read_text() == "Terminated\n"
    assert (run / "termination-time").read_text() == "2026-12-25T10:02:00Z\n"
    assert json.loads((run / "instance-action").read_text()) == {"action": "terminate", "time": "2026-12-25T10:02:00Z"}
    assert json.loads((run / "rebalance").read_text()) == {"noticeTime": "2026-12-25T09:58:00Z"}
    assert stat.S_IMODE((run / "metadata.json").stat().st_mode) == 0o600

    helper.write_run(str(run), tree("InService"))
    assert sorted(os.listdir(run)) == ["group-name", "metadata.json", "target-lifecycle-state"]


def test_scripts_run_once_per_event_and_actions_are_completed(cfg, hooks, tmp_path):
    root, out = hooks
    http = Http()
    state = {}

    def look(t):
        nonlocal state
        state = helper.step(cfg, t, state, str(root), str(tmp_path / "run"), post=http)

    look(tree())
    assert os.listdir(out) == [] and http.calls == []

    # the termination warning: once, however often the helper looks
    t = tree("Terminated", spot="2026-12-25T10:02:00Z")
    look(t)
    look(t)
    assert len(runs(out, "termination-warning")) == 1
    env = env_of(out, "termination-warning")
    assert env["ASG_TERMINATION_TIME"] == "2026-12-25T10:02:00Z"
    assert (env["ASG_GROUP_NAME"], env["ASG_TARGET_LIFECYCLE_STATE"], env["ASG_VM_ID"]) == ("web", "Terminated", VM)

    t = tree("Terminated", spot="2026-12-25T10:02:00Z", rebalance="2026-12-25T09:58:00Z")
    look(t)
    assert env_of(out, "rebalance")["ASG_REBALANCE_NOTICE_TIME"] == "2026-12-25T09:58:00Z"

    # a terminating hook for the instance and one for a webhook: the scripts once, only the first completed
    t = tree("Terminated", actions=[("drain", TERMINATING, True), ("cmdb", TERMINATING, False)])
    look(t)
    look(t)
    assert len(runs(out, "terminating")) == 1
    env = env_of(out, "terminating")
    assert (env["ASG_LIFECYCLE_TRANSITION"], env["ASG_LIFECYCLE_HOOK_NAMES"]) == (TERMINATING, "drain cmdb")
    assert http.calls == [("POST", f"{API}/v2/instances/{VM}/complete-lifecycle-action", {"X-Auth-Token": "tok"},
                           {"lifecycle_hook_name": "drain", "result": "CONTINUE"})]
    assert len(runs(out, "termination-warning")) == 1  # the warning is not new


def test_a_failed_script_abandons_and_completing_is_retried(cfg, hooks, tmp_path):
    root, out = hooks
    (out / "fail-launching").write_text("")
    http = Http(status=0)  # the API cannot be reached
    t = tree("InService", actions=[("setup", LAUNCHING, True)])
    state = helper.step(cfg, t, {}, str(root), str(tmp_path), post=http)
    assert state["to-complete"] == [{"id": "a-setup", "hook": "setup", "transition": LAUNCHING, "result": "ABANDON"}]

    http.status = 200
    state = helper.step(cfg, t, state, str(root), str(tmp_path), post=http)
    assert state["to-complete"] == [] and len(runs(out, "launching")) == 1
    assert [c[3] for c in http.calls] == [{"lifecycle_hook_name": "setup", "result": "ABANDON"}] * 2

    # an action that is gone is not completed any more
    state = helper.step(cfg, t, {"actions": [], "to-complete": [{"id": "x", "hook": "old", "transition": LAUNCHING,
                                                                  "result": "CONTINUE"}]},
                        str(root), str(tmp_path), runner=lambda *a: True, post=http)
    assert len(http.calls) == 3 and state["to-complete"] == []


def test_complete_false_runs_the_scripts_only(cfg, hooks, tmp_path):
    root, out = hooks
    cfg["complete"] = False
    http = Http()
    helper.step(cfg, tree("Terminated", actions=[("drain", TERMINATING, True)]), {}, str(root), str(tmp_path), post=http)
    assert len(runs(out, "terminating")) == 1 and http.calls == []


def test_main_looks_once(tmp_path, hooks, monkeypatch):
    root, out = hooks
    conf = tmp_path / "helper.conf"
    conf.write_text("[helper]\nimds-url = http://imds.test/vendor_data2.json\n")
    monkeypatch.setattr(helper, "http", Http({"http://imds.test/vendor_data2.json": (
        200, {"autoscaling": tree("Terminated", spot="2026-12-25T10:02:00Z")})}))
    args = ["--config", str(conf), "--hooks-dir", str(root), "--run-dir", str(tmp_path / "run"),
            "--state-file", str(tmp_path / "lib" / "state.json")]
    assert helper.main(args) == 0
    assert helper.main(args) == 0
    assert len(runs(out, "termination-warning")) == 1
    assert json.loads((tmp_path / "lib" / "state.json").read_text())["termination-time"] == "2026-12-25T10:02:00Z"

    monkeypatch.setattr(helper, "http", Http(status=0))
    assert helper.main(args) == 1
