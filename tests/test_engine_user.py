"""`ovirt-autoscaling-setup engine-user`: the aaa-jdbc user, its role in the engine, the files"""
import os
import re
import stat
import subprocess
from pathlib import Path

import ovirtsdk4.types as types
import pytest

from ovirt_autoscaling import config, engine_user, host, setup_tool

ENGINE_URL = "https://engine.example.com/ovirt-engine/api"
ALL_PERMITS = sorted(engine_user.PERMITS) + ["manipulate_roles", "configure_engine", "migrate_vm"]


class FakeAaa:
    """ovirt-aaa-jdbc-tool on the host: users and their passwords"""

    def __init__(self, root: Path):
        self.root = root
        self.users: dict[str, str | None] = {}
        self.calls: list[list[str]] = []
        self.fail_reset = False

    def run(self, cmd, env=None, **kwargs):
        assert cmd[:3] == ["chroot", str(self.root), engine_user.AAA_TOOL]
        args = cmd[3:]
        self.calls.append(args)
        out = "Picked up JAVA_TOOL_OPTIONS: -Dcom.redhat.fips=false\n"
        if args[:2] == ["user", "show"]:
            if args[2] in self.users:
                return subprocess.CompletedProcess(cmd, 0, out + f"Name: {args[2]}\n", "")
            return subprocess.CompletedProcess(cmd, 4, out, f"user {args[2]} not found\n")
        if args[:2] == ["user", "add"]:
            self.users[args[2]] = None
            return subprocess.CompletedProcess(cmd, 0, out + "user added successfully\n", "")
        if args[:2] == ["user", "password-reset"]:
            if self.fail_reset:
                return subprocess.CompletedProcess(cmd, 1, out, "Password does not comply with policy\n")
            source = next(a.split("=", 1)[1] for a in args if a.startswith("--password="))
            assert source == f"env:{engine_user.PASSWORD_ENV}"
            assert any(re.fullmatch(r"--password-valid-to=\d{4}-\d\d-\d\d \d\d:\d\d:\d\dZ", a) for a in args)
            self.users[args[2]] = env[engine_user.PASSWORD_ENV]
            return subprocess.CompletedProcess(cmd, 0, out + "updating user...\n", "")
        raise AssertionError(f"unexpected {args}")


class _Permits:
    def __init__(self, engine, role):
        self.engine, self.role = engine, role

    def list(self):
        return [types.Permit(id=self.engine.permit_ids[n], name=n) for n in sorted(self.role["permits"])]

    def add(self, permit):
        self.role["permits"].add(self.engine.permit_names[permit.id])
        return permit

    def permit_service(self, permit_id):
        engine, role = self.engine, self.role

        class _One:
            def remove(self):
                role["permits"].discard(engine.permit_names[permit_id])
        return _One()


class FakeEngine:
    """The users, roles and system permissions of the engine API, as ovirtsdk4 services"""

    def __init__(self):
        self.permit_ids = {name: str(i + 1) for i, name in enumerate(ALL_PERMITS)}
        self.permit_names = {v: k for k, v in self.permit_ids.items()}
        self.users = [types.User(id="u-admin", user_name="admin@internal-authz")]
        self.roles = {"r-super": {"name": "SuperUser", "permits": set(ALL_PERMITS), "administrative": True}}
        self.permissions: list[tuple[str, str]] = [("u-admin", "r-super")]
        self.closed = False

    def system_service(self):
        return self

    def close(self):
        self.closed = True

    def users_service(self):
        engine = self

        class _Users:
            def list(self):
                return list(engine.users)

            def add(self, user):
                assert user.domain.name == "internal-authz"
                added = types.User(id=f"u-{len(engine.users)}", user_name=user.user_name)
                engine.users.append(added)
                return added
        return _Users()

    def roles_service(self):
        engine = self

        class _Roles:
            def list(self):
                return [types.Role(id=i, name=r["name"]) for i, r in engine.roles.items()]

            def add(self, role):
                role_id = f"r-{len(engine.roles)}"
                engine.roles[role_id] = {"name": role.name, "administrative": role.administrative,
                                         "permits": {engine.permit_names[p.id] for p in role.permits}}
                return types.Role(id=role_id, name=role.name)

            def role_service(self, role_id):
                class _Role:
                    def permits_service(self):
                        return _Permits(engine, engine.roles[role_id])
                return _Role()
        return _Roles()

    def permissions_service(self):
        engine = self

        class _Permissions:
            def list(self):
                return [types.Permission(user=types.User(id=u), role=types.Role(id=r)) for u, r in engine.permissions]

            def add(self, permission):
                engine.permissions.append((permission.user.id, permission.role.id))
                return permission
        return _Permissions()

    def role(self, name):
        return next(r for r in self.roles.values() if r["name"] == name)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    root = tmp_path / "host"
    (root / "etc").mkdir(parents=True)
    (root / "etc" / "group").write_text(f"root:x:0:\novirt-autoscaling:x:{os.getgid()}:\n")
    tool = root / engine_user.AAA_TOOL.lstrip("/")
    tool.parent.mkdir(parents=True)
    tool.touch()
    (root / "root").mkdir()
    (root / "root" / "admin.pw").write_text("admin-secret\n")
    monkeypatch.setenv(host.HOST_ROOT_ENV, str(root))
    monkeypatch.setattr(config, "CONF_DIR", tmp_path / "etc")
    monkeypatch.setattr(config, "RUN_DIR", tmp_path / "run")
    monkeypatch.setattr(config, "OVIRT_URL", ENGINE_URL)
    monkeypatch.setattr(config, "OVIRT_CA_FILE", "/etc/pki/ovirt-engine/ca.pem")
    monkeypatch.setattr(config, "OVIRT_USERNAME", None)
    monkeypatch.setattr(config, "OVIRT_PASSWORD", None)
    monkeypatch.setattr(config, "LB_USERNAME", None)

    aaa, engine, logins = FakeAaa(root), FakeEngine(), []
    monkeypatch.setattr(subprocess, "run", aaa.run)

    def connect(url, username, password, ca_file):
        logins.append((url, username, password, ca_file))
        return engine
    monkeypatch.setattr(engine_user, "connect", connect)

    def run(*extra):
        return setup_tool.main(["engine-user", "--admin-password-file", "/root/admin.pw", *extra])
    run.aaa, run.engine, run.logins, run.etc = aaa, engine, logins, tmp_path / "etc"
    return run


def _secret(etc: Path) -> str:
    return (etc / engine_user.SECRET_NAME).read_text().strip()


def test_the_user_its_role_and_files(setup, capsys):
    conf = setup.etc / "conf.d" / engine_user.CONF_NAME
    conf.parent.mkdir(parents=True)
    conf.write_text("[OVIRT]\nusername = admin@internal\npassword = admin-secret\n")

    assert setup() == 0
    out = capsys.readouterr().out
    # the administrator logged in once, with the password of the file
    assert setup.logins == [(ENGINE_URL, "admin@internal", "admin-secret", "/etc/pki/ovirt-engine/ca.pem")]
    # the password went through the environment only, and is in the secret file only
    password = setup.aaa.users["ovirt-autoscaling"]
    assert password and len(password) >= 32 and _secret(setup.etc) == password
    assert not any(password in arg for call in setup.aaa.calls for arg in call)
    assert password not in out
    secret = setup.etc / engine_user.SECRET_NAME
    assert stat.S_IMODE(secret.stat().st_mode) == 0o640 and secret.stat().st_gid == os.getgid()
    assert not secret.with_name("engine.secret.new").exists()

    engine = setup.engine
    assert any(u.user_name == "ovirt-autoscaling@internal-authz" for u in engine.users)
    role = engine.role("AutoscalingService")
    assert role["permits"] == set(engine_user.PERMITS) and role["administrative"] is True
    user_id = next(u.id for u in engine.users if u.user_name.startswith("ovirt-autoscaling@"))
    role_id = next(i for i, r in engine.roles.items() if r["name"] == "AutoscalingService")
    assert (user_id, role_id) in engine.permissions
    assert engine.closed

    # the service works as the user; the former account stays the one for the provider
    values = config.load([conf], environ={})
    assert values["OVIRT_USERNAME"] == "ovirt-autoscaling@internal"
    assert values["OVIRT_PASSWORD_FILE"] == str(secret) and values["OVIRT_PASSWORD"] is None
    assert (values["LB_USERNAME"], values["LB_PASSWORD"]) == ("admin@internal", "admin-secret")
    assert "password = admin-secret" in conf.with_name("40-ovirt.conf.bak").read_text()
    assert "Restart ovirt-autoscaling" in out and "ovirt-provider-ovn is still asked as admin@internal" in out


def test_a_second_run_changes_nothing_and_rotate_sets_a_new_password(setup, capsys):
    conf = setup.etc / "conf.d" / engine_user.CONF_NAME
    conf.parent.mkdir(parents=True)
    conf.write_text("[OVIRT]\nusername = admin@internal\npassword = admin-secret\n")
    assert setup() == 0
    first = _secret(setup.etc)
    backup = conf.with_name("40-ovirt.conf.bak").read_text()
    capsys.readouterr()

    assert setup() == 0
    out = capsys.readouterr().out
    assert _secret(setup.etc) == first and setup.aaa.users["ovirt-autoscaling"] == first
    assert "keeps its password" in out and "Added" not in out and "Gave" not in out
    assert len(setup.engine.users) == 2 and len(setup.engine.permissions) == 2
    # the backup of the former file and the provider account survive
    assert conf.with_name("40-ovirt.conf.bak").read_text() == backup
    assert config.load([conf], environ={})["LB_USERNAME"] == "admin@internal"

    assert setup("--rotate") == 0
    assert _secret(setup.etc) != first and setup.aaa.users["ovirt-autoscaling"] == _secret(setup.etc)


def test_the_role_gets_exactly_its_permits_again(setup, capsys):
    assert setup() == 0
    role = setup.engine.role("AutoscalingService")
    role["permits"] -= {"create_vm", "tag_management"}
    role["permits"] |= {"manipulate_roles"}
    capsys.readouterr()

    assert setup() == 0
    assert role["permits"] == set(engine_user.PERMITS)
    assert "added create_vm, tag_management; removed manipulate_roles" in capsys.readouterr().out


def test_without_a_former_account_nothing_is_kept_for_the_provider(setup):
    assert setup() == 0
    conf = setup.etc / "conf.d" / engine_user.CONF_NAME
    assert "[LOAD_BALANCING]" not in conf.read_text()
    assert not conf.with_name("40-ovirt.conf.bak").exists()


def test_a_refused_password_changes_no_file(setup, capsys):
    setup.aaa.users["ovirt-autoscaling"] = "old"
    setup.aaa.fail_reset = True
    assert setup() == 1
    err = capsys.readouterr().err
    assert "password-reset ovirt-autoscaling failed: Password does not comply with policy" in err
    assert "JAVA_TOOL_OPTIONS" not in err
    assert not (setup.etc / engine_user.SECRET_NAME).exists()
    assert not (setup.etc / "engine.secret.new").exists()
    assert setup.engine.role("SuperUser") and len(setup.engine.roles) == 1


def test_a_password_elsewhere_is_reported(setup, capsys):
    main = setup.etc / "ovirt-autoscaling.conf"
    main.parent.mkdir(parents=True)
    main.write_text("[OVIRT]\npassword = old\n")
    assert setup() == 0
    assert f"{main} sets [OVIRT] password too" in capsys.readouterr().err


def test_the_readme_lists_the_permits():
    readme = (Path(__file__).parent.parent / "README.md").read_text()
    section = readme.split("Permits of the role AutoscalingService", 1)[1].split("\n#", 1)[0]
    assert set(re.findall(r"^\| `([a-z_]+)` \|", section, re.M)) == set(engine_user.PERMITS)
