"""Stage 11: the metadata of instances (GET /v2/instances/{id}/metadata) and who may read it"""
import subprocess
import uuid
from datetime import timedelta
from types import SimpleNamespace

import httpx
import pytest
from aioresponses import aioresponses
from sqlalchemy import update

from ovirt_autoscaling import config, lifecycle, metadata
from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.auth.authenticator import Authenticator
from ovirt_autoscaling.auth.plugins import AuthorizationByRole
from ovirt_autoscaling.db import crud
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.db.models import Instance
from tests.conftest import FakeClock, make_controller, make_group, make_instance, requires_db, run_with_db, settle
from tests.test_auth import PASSWORDS, SUPER_USER, TOKENS, USERS, FakeEngine, bearer, engine_client
from tests.test_lifecycle import hooked_group

READ_ONLY_ADMIN = "def0000c-0000-0000-0000-def00000000c"
API_URL = "https://engine.test/ovirt-autoscaling-api"


@pytest.fixture(autouse=True)
def reader(monkeypatch):
    """reader@internal: the account of the hypervisors, with ReadOnlyAdmin on System"""
    monkeypatch.setitem(USERS, "reader@internal", {"id": "u-reader", "principal": "p-reader", "groups": [],
                                                   "roles": [READ_ONLY_ADMIN], "permissions": [READ_ONLY_ADMIN]})
    monkeypatch.setitem(TOKENS, "sso-reader", ("reader@internal", "sso"))
    monkeypatch.setitem(PASSWORDS, "reader@internal", "reads")
    monkeypatch.setattr(config, "API_PUBLIC_URL", API_URL)
    monkeypatch.setattr(config, "AUTH_METADATA_READER_ROLE_ID", READ_ONLY_ADMIN)


def run_api(scenario, monkeypatch, clock=None):
    """scenario(client, controller, engine): tokens checked by the fake engine, users with SuperUser"""
    controller = make_controller(clock=clock or FakeClock())
    engine = FakeEngine()
    users = Authenticator(AuthorizationByRole(engine_client(), SUPER_USER), cache_seconds=60)
    readers = Authenticator(AuthorizationByRole(users.plugin.engine, READ_ONLY_ADMIN), cache_seconds=60,
                            owns_engine=False, purpose="read the metadata of instances")
    monkeypatch.setattr(main, "controller", controller)
    monkeypatch.setattr(main, "authenticator", users)
    monkeypatch.setattr(main, "metadata_readers", readers)

    async def wrapped():
        with aioresponses(passthrough=["http://test"]) as mock:
            engine.install(mock)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                         base_url="http://test/v2") as client:
                try:
                    await scenario(client, controller, engine)
                finally:
                    await users.close()

    run_with_db(wrapped)


async def launch_one(controller, group):
    await controller.evaluate_and_scale(str(group.id))
    await settle(controller)
    async with get_db() as db:
        [inst] = await crud.get_instances_by_group(db, group.id)
    return inst


def token(value):
    return {"X-Auth-Token": value}


@requires_db
def test_the_tree_follows_the_instance_through_its_life(monkeypatch):
    clock = FakeClock()

    async def scenario(client, controller, engine):
        async with get_db() as db:
            group = await make_group(db, desired=1, min_size=0, notice=120)
        inst = await launch_one(controller, group)
        assert inst.lifecycle_state == lifecycle.IN_SERVICE and inst.instance_token
        path = f"/instances/{inst.instance_id}/metadata"

        resp = await client.get(path, headers=token(inst.instance_token))
        assert resp.status_code == 200, resp.text
        tree = resp.json()
        assert tree["autoscaling"] == {"group-name": "runners", "target-lifecycle-state": "InService"}
        assert tree["tags"] == {"team": "ci", "aws:autoscaling:groupName": "runners"}
        vm = str(inst.instance_id)
        assert tree["lifecycle"] == {"api-url": API_URL, "vm-id": vm, "instance-token": inst.instance_token,
                                     "complete-url": f"{API_URL}/v2/instances/{vm}/complete-lifecycle-action",
                                     "actions": []}
        assert "spot" not in tree and "events" not in tree
        assert tree["cloud-init"].startswith("#!/bin/sh\n")

        # scheduled to be replaced (an instance refresh, the maximum lifetime)
        async with get_db() as db:
            await db.execute(update(Instance).where(Instance.id == inst.id)
                             .values(rebalance_recommended_at=clock() - timedelta(seconds=30)))
            await db.commit()
        tree = (await client.get(path, headers=token(inst.instance_token))).json()
        assert tree["events"] == {"recommendations": {"rebalance": {"noticeTime": metadata.iso(clock() - timedelta(seconds=30))}}}

        # scale in: the termination warning, like a Spot interruption notice
        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 0})
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        tree = (await client.get(path, headers=token(inst.instance_token))).json()
        when = metadata.iso(clock() + timedelta(seconds=120))
        assert tree["autoscaling"]["target-lifecycle-state"] == "Terminated"
        assert tree["spot"] == {"instance-action": {"action": "terminate", "time": when}, "termination-time": when}

        # gone: its token is nobody's any more
        clock.advance(121)
        await controller.evaluate_and_scale(str(group.id))
        await settle(controller)
        assert (await client.get(path, headers=bearer("sso-admin"))).status_code == 404
        assert (await client.get(path, headers=token(inst.instance_token))).status_code == 401

    run_api(scenario, monkeypatch, clock)


@requires_db
def test_who_may_read_and_complete(monkeypatch):
    async def scenario(client, controller, engine):
        async with get_db() as db:
            group = await make_group(db, desired=1, min_size=0)
            other = await make_instance(db, await make_group(db, name="others"))
            await db.execute(update(Instance).where(Instance.id == other.id).values(instance_token="other-token"))
            await db.commit()
        inst = await launch_one(controller, group)
        path = f"/instances/{inst.instance_id}/metadata"
        complete = f"/instances/{inst.instance_id}/complete-lifecycle-action"

        assert (await client.get(path)).status_code == 401
        resp = await client.get(path, headers=token("other-token"))
        assert resp.status_code == 403 and resp.json()["detail"] == "The token of another instance"
        assert engine.calls["token-info"] == 0  # instance tokens never go to the SSO
        assert (await client.get(path, headers=bearer("nonsense"))).status_code == 401
        for user in ("sso-reader", "sso-admin", "web-admin"):
            assert (await client.get(path, headers=bearer(user))).status_code == 200, user
        resp = await client.get(path, headers=bearer("sso-bob"))
        assert resp.status_code == 403 and "manage autoscaling" in resp.json()["detail"]
        # the reader's check is remembered
        calls = engine.calls["token-info"]
        assert (await client.get(path, headers=bearer("sso-reader"))).status_code == 200
        assert engine.calls["token-info"] == calls
        assert (await client.get(f"/instances/{uuid.uuid4()}/metadata", headers=bearer("sso-reader"))).status_code == 404

        # completing: the instance or a user, not a reader
        body = {"result": "CONTINUE"}
        assert (await client.post(complete, json=body, headers=bearer("sso-reader"))).status_code == 403
        assert (await client.post(complete, json=body, headers=token("other-token"))).status_code == 403
        resp = await client.post(complete, json=body, headers=token(inst.instance_token))
        assert resp.status_code == 404 and "no open lifecycle action" in resp.json()["detail"]

        # without the setting, readers are only users
        monkeypatch.setattr(config, "AUTH_METADATA_READER_ROLE_ID", "")
        main.metadata_readers.clear()
        assert (await client.get(path, headers=bearer("sso-reader"))).status_code == 403

    run_api(scenario, monkeypatch)


@requires_db
def test_the_instance_completes_the_actions_of_hooks_without_a_target(monkeypatch):
    async def scenario(client, controller, engine):
        group = await hooked_group(transition=lifecycle.TERMINATING_TRANSITION, target=False, desired=1, min_size=0)
        inst = await launch_one(controller, group)
        async with get_db() as db:
            await crud.update_autoscaling_group(db, group.id, {"desired_capacity": 0})
        await controller.evaluate_and_scale(str(group.id))   # scale in: Terminating
        await controller.evaluate_and_scale(str(group.id))   # the hook: Terminating:Wait
        await settle(controller)

        tree = (await client.get(f"/instances/{inst.instance_id}/metadata", headers=token(inst.instance_token))).json()
        assert tree["autoscaling"]["target-lifecycle-state"] == "Terminated" and "spot" not in tree
        [action] = tree["lifecycle"]["actions"]
        assert (action["lifecycle-hook-name"], action["lifecycle-transition"], action["for-instance"]) == (
            "hook", lifecycle.TERMINATING_TRANSITION, True)

        resp = await client.post(f"/instances/{inst.instance_id}/complete-lifecycle-action",
                                 json={"lifecycle_hook_name": "hook", "result": "CONTINUE"},
                                 headers=token(inst.instance_token))
        assert resp.status_code == 200, resp.text
        assert (resp.json()["result"], resp.json()["completed_by"]) == ("CONTINUE", "api")
        tree = (await client.get(f"/instances/{inst.instance_id}/metadata", headers=token(inst.instance_token))).json()
        assert tree["lifecycle"]["actions"] == []

    run_api(scenario, monkeypatch)


# ---- the tree without a database ----

def fake(lifecycle_state="InService", status="up", termination_time=None, rebalance=None,
         helper=True, init_kind=None, tags=None):
    inst = SimpleNamespace(instance_id=uuid.UUID(int=1), lifecycle_state=lifecycle_state, status=status,
                           termination_time=termination_time, rebalance_recommended_at=rebalance, instance_token="tok")
    group = SimpleNamespace(name="web", tags={"env": "prod", "tier": "front"})
    version = SimpleNamespace(tags=tags or {"tier": "web", "os": "rhel"}, lifecycle_helper=helper, init_kind=init_kind)
    return inst, group, version


@pytest.mark.parametrize("state, status, target", [
    ("Pending", "image_locked", "InService"),
    ("Pending:Wait", "up", "InService"),
    ("InService", "up", "InService"),
    ("InService:TerminationNotice", "terminating", "Terminated"),
    ("Terminating", "terminating", "Terminated"),
    ("Terminating:Wait", "terminating", "Terminated"),
    ("Terminating:Proceed", "terminating", "Terminated"),
    ("Pending", "failed", "Terminated"),
    ("EnteringStandby", "standby", "Standby"),
    ("Standby", "standby", "Standby"),
    ("Detaching", "detaching", "Detached"),
])
def test_target_lifecycle_states(state, status, target):
    inst, _, _ = fake(state, status)
    assert metadata.target_lifecycle_state(inst) == target


def test_tags_of_the_version_and_the_group():
    inst, group, version = fake()
    assert metadata.build(inst, group, version, [], API_URL)["tags"] == {
        "tier": "front", "os": "rhel", "env": "prod", "aws:autoscaling:groupName": "web"}


def test_the_helper_comes_with_cloud_init_guests_only():
    for helper, kind in ((False, None), (True, "ignition"), (True, "sysprep")):
        inst, group, version = fake(helper=helper, init_kind=kind)
        assert "cloud-init" not in metadata.build(inst, group, version, [], API_URL)
    inst, group, _ = fake()
    assert "cloud-init" not in metadata.build(inst, group, None, [], API_URL)

def test_the_helper_part_is_a_vendor_script_that_installs_it(tmp_path):
    """A shell script, not #cloud-config: user data would replace its write_files and runcmd"""
    inst, group, version = fake(init_kind="cloud_init")
    part = metadata.build(inst, group, version, [], API_URL, ca_pem="-----BEGIN CERTIFICATE-----\n")["cloud-init"]
    assert part.startswith("#!/bin/sh\n")

    # run it with the paths under tmp_path and a systemctl that records its calls
    root, bin_ = tmp_path / "root", tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "systemctl").write_text(f"#!/bin/sh\necho \"$@\" >> {tmp_path}/systemctl.log\n")
    (bin_ / "systemctl").chmod(0o755)
    script = part.replace("'/", f"'{root}/")
    subprocess.run(["sh", "-c", script], check=True, env={"PATH": f"{bin_}:/usr/bin:/bin"})

    def file(path):
        p = root / path.lstrip("/")
        return p.read_text(), oct(p.stat().st_mode & 0o777)

    assert file(metadata.HELPER_PATH) == (metadata.helper_source(), "0o755")
    conf, mode = file(metadata.HELPER_CONF)
    assert mode == "0o600"
    assert f"api-url = {API_URL}\n" in conf and "instance-token = tok\n" in conf
    assert f"ca-file = {metadata.HELPER_CA}\n" in conf
    assert file(metadata.HELPER_CA)[0].startswith("-----BEGIN CERTIFICATE-----")
    assert "ExecStart=/bin/sh -c 'exec \"$$(command -v python3" in file("/etc/systemd/system/ovirt-asg-helper.service")[0]
    assert sorted(p.name for p in (root / "etc/ovirt-autoscaling/hooks.d").iterdir()) == sorted(metadata.HOOK_DIRS)
    assert (tmp_path / "systemctl.log").read_text() == "daemon-reload\nenable --now ovirt-asg-helper.timer\n"
    # the instance token is in the script only base64-encoded, like every file
    assert "tok\n" not in part
