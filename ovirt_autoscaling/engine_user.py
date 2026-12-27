"""
`ovirt-autoscaling-setup engine-user`: the engine account of the service.

Like ovirt-ovn-metadata-agent, the service gets a user of its own in the internal profile
(aaa-jdbc) instead of admin@internal. Here the steps the agent leaves to the administrator are done
by the setup, and every step can be repeated safely:

1. `ovirt-aaa-jdbc-tool user add ovirt-autoscaling` (on the engine host), if the user is missing.
2. A random password (`user password-reset`, valid PASSWORD_YEARS years) goes to
   /etc/ovirt-autoscaling/engine.secret, mode 0640, group ovirt-autoscaling, and is never
   printed. A user that exists keeps its password unless the file is missing or --rotate is given.
3. Through the engine API, as an administrator: the user is added to the engine, the role
   AutoscalingService gets exactly PERMITS, and the user gets the role on the whole system. An
   administrative role on the system lets the user read every object, like ReadOnlyAdmin (whose
   only permit is login).
4. conf.d/40-ovirt.conf: [OVIRT] username and password-file. The account it named before keeps
   working for ovirt-provider-ovn as [LOAD_BALANCING] username / password: engine-setup lets only
   admin@internal change OVN (auth-plugin AuthorizationByUserName of the provider).
"""
import configparser
import datetime
import os
import secrets
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from ovirt_autoscaling import config, host

USER = "ovirt-autoscaling"
PROFILE = "internal"
AUTHZ = "internal-authz"
PRINCIPAL = f"{USER}@{PROFILE}"
ROLE = "AutoscalingService"
ROLE_DESCRIPTION = "ovirt-autoscaling: launches, changes and removes the VMs of autoscaling groups"
AAA_TOOL = "/usr/bin/ovirt-aaa-jdbc-tool"
SECRET_NAME = "engine.secret"
CONF_NAME = "40-ovirt.conf"
PASSWORD_YEARS = 10
PASSWORD_ENV = "OVIRT_AUTOSCALING_ENGINE_PASSWORD"

# The permits of the role, and why the service needs them
PERMITS = {
    "login": "log in",
    "create_vm": "launch a VM from the template of a launch template version",
    "delete_vm": "terminate a VM",
    "edit_vm_properties": "CPU, memory and the initialization (cloud-init, ignition, sysprep) of a new VM",
    "edit_admin_vm_properties": "placement of a new VM: pinned hosts",
    "change_vm_custom_properties": "custom properties of a launch template version",
    "run_vm": "start a new VM",
    "stop_vm": "power a VM off before it is removed",
    "shut_down_vm": "shut a VM down before it is removed",
    "configure_vm_network": "the vNIC profiles of a version on the NICs of a new VM",
    "configure_vm_storage": "the disks of a new VM",
    "create_disk": "the disks cloned from the template",
    "attach_disk": "the disks cloned from the template",
    "edit_disk_properties": "grow a disk to disk_size_gb",
    "delete_disk": "the disks of a removed VM",
    "assign_cpu_profile": "the CPU profile of a version",
    "manipulate_affinity_groups": "affinity groups of a version",
    "tag_management": "affinity labels of a version",
    "inject_external_events": "events of the service in the engine",
    "consume_quota": "data centers that enforce quota",
    "create_network_vnic_profile": "the vNIC profile of a group (its network and security groups)",
    "configure_network_vnic_profile": "the vNIC profile of a group (its network and security groups)",
    "delete_network_vnic_profile": "the vNIC profile of a group (its network and security groups)",
}


class EngineUserError(Exception):
    pass


# ---- the user in aaa-jdbc (on the engine host) ----

def _aaa(args: list[str], password: str | None = None) -> subprocess.CompletedProcess:
    if not host.path(AAA_TOOL).exists():
        raise EngineUserError(f"{AAA_TOOL} not found: run this on the engine host")
    env = dict(os.environ)
    if password is not None:
        env[PASSWORD_ENV] = password
    return subprocess.run(host.command([AAA_TOOL, *args]), capture_output=True, text=True, env=env)


def _failed(what: str, result: subprocess.CompletedProcess) -> EngineUserError:
    lines = [line for line in (result.stderr + result.stdout).splitlines() if "JAVA_TOOL_OPTIONS" not in line]
    return EngineUserError(f"{what} failed: {' '.join(lines).strip() or f'exit code {result.returncode}'}")


def aaa_user_exists() -> bool:
    result = _aaa(["user", "show", USER])
    if result.returncode == 0:
        return True
    if "not found" in result.stdout + result.stderr:
        return False
    raise _failed(f"ovirt-aaa-jdbc-tool user show {USER}", result)


def aaa_add_user() -> None:
    result = _aaa(["user", "add", USER, "--attribute=firstName=ovirt", "--attribute=lastName=autoscaling",
                   "--attribute=description=The engine account of ovirt-autoscaling"])
    if result.returncode != 0:
        raise _failed(f"ovirt-aaa-jdbc-tool user add {USER}", result)


def aaa_set_password(password: str, now: datetime.datetime | None = None) -> datetime.datetime:
    """The password goes through the environment, never the command line; returns its expiry"""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    valid_to = now.replace(microsecond=0) + datetime.timedelta(days=365 * PASSWORD_YEARS)
    result = _aaa(["user", "password-reset", USER, f"--password=env:{PASSWORD_ENV}",
                   f"--password-valid-to={valid_to.strftime('%Y-%m-%d %H:%M:%S')}Z"], password=password)
    if result.returncode != 0:
        raise _failed(f"ovirt-aaa-jdbc-tool user password-reset {USER}", result)
    return valid_to


# ---- the user, its role and its permission in the engine ----

@dataclass
class EngineChanges:
    user_added: bool = False
    role_added: bool = False
    permits_added: list[str] = field(default_factory=list)
    permits_removed: list[str] = field(default_factory=list)
    permission_added: bool = False


def configure_engine(connection) -> EngineChanges:
    """User, role and system permission, through an ovirtsdk4 connection of an administrator"""
    import ovirtsdk4.types as types

    changes = EngineChanges()
    system = connection.system_service()

    users = system.users_service()
    user = next((u for u in users.list() if u.user_name == f"{USER}@{AUTHZ}"), None)
    if user is None:
        user = users.add(types.User(user_name=f"{USER}@{AUTHZ}", domain=types.Domain(name=AUTHZ)))
        changes.user_added = True

    # permit names of the engine -> ids: the permits of SuperUser are all of them
    roles = system.roles_service()
    all_roles = roles.list()
    superuser = next(r for r in all_roles if r.name == "SuperUser")
    known = {p.name: p.id for p in roles.role_service(superuser.id).permits_service().list()}
    unknown = sorted(set(PERMITS) - set(known))
    if unknown:
        raise EngineUserError(f"The engine has no permits {', '.join(unknown)}")

    role = next((r for r in all_roles if r.name == ROLE), None)
    if role is None:
        role = roles.add(types.Role(
            name=ROLE, description=ROLE_DESCRIPTION, administrative=True,
            permits=[types.Permit(id=known[name]) for name in sorted(PERMITS)],
        ))
        changes.role_added = True
    else:
        permits = roles.role_service(role.id).permits_service()
        have = {p.name: p.id for p in permits.list()}
        for name in sorted(set(PERMITS) - set(have)):
            permits.add(types.Permit(id=known[name]))
            changes.permits_added.append(name)
        for name in sorted(set(have) - set(PERMITS)):
            permits.permit_service(have[name]).remove()
            changes.permits_removed.append(name)

    permissions = system.permissions_service()
    granted = any(p.user is not None and p.user.id == user.id and p.role.id == role.id for p in permissions.list())
    if not granted:
        permissions.add(types.Permission(role=types.Role(id=role.id), user=types.User(id=user.id)))
        changes.permission_added = True
    return changes


def connect(url: str, username: str, password: str, ca_file: str):
    import ovirtsdk4 as sdk

    connection = sdk.Connection(url=url, username=username, password=password, ca_file=ca_file)
    try:
        connection.test(raise_exception=True)
    except sdk.Error as e:
        connection.close()
        raise EngineUserError(f"Cannot log in to {url} as {username}: {e}") from None
    return connection


# ---- the files of the service ----

def write_secret(path: Path, password: str) -> None:
    from ovirt_autoscaling.db.setup import write_private_conf

    write_private_conf(path, [password])


def _read(path: Path) -> configparser.ConfigParser:
    parser = configparser.ConfigParser(interpolation=None)
    parser.read(str(path), encoding="utf-8")
    return parser


def _get(parser: configparser.ConfigParser, section: str, key: str) -> str | None:
    return parser[section].get(key) if parser.has_section(section) else None


def write_conf(conf_dir: Path, secret: Path) -> dict:
    """
    conf.d/40-ovirt.conf for the user of the service. A former file of another account is kept as
    40-ovirt.conf.bak, and that account stays the one for ovirt-provider-ovn unless
    [LOAD_BALANCING] names one already. A file written here before keeps its provider account.
    """
    from ovirt_autoscaling.db.setup import write_private_conf

    path = conf_dir / "conf.d" / CONF_NAME
    backup = None
    provider = (None, None)
    if path.exists():
        current = _read(path)
        if _get(current, "OVIRT", "username") == PRINCIPAL:
            provider = (_get(current, "LOAD_BALANCING", "username"), _get(current, "LOAD_BALANCING", "password"))
        else:
            backup = path.with_name(CONF_NAME + ".bak")
            write_private_conf(backup, path.read_text(encoding="utf-8").rstrip("\n").splitlines())
            old = (_get(current, "OVIRT", "username"), _get(current, "OVIRT", "password"))
            if not all(old):
                old = (config.OVIRT_USERNAME, config.OVIRT_PASSWORD)
            if all(old) and old[0] != PRINCIPAL and not config.LB_USERNAME:
                provider = old
    elif config.OVIRT_USERNAME and config.OVIRT_PASSWORD and config.OVIRT_USERNAME != PRINCIPAL \
            and not config.LB_USERNAME:
        provider = (config.OVIRT_USERNAME, config.OVIRT_PASSWORD)

    lines = ["# Written by ovirt-autoscaling-setup engine-user", "[OVIRT]",
             f"username = {PRINCIPAL}", f"password-file = {secret}"]
    if all(provider):
        lines += ["", "# ovirt-provider-ovn lets only its admin account change OVN (load balancer members,",
                  "# ports): the account used before. Remove this once the provider authorizes",
                  f"# {PRINCIPAL} (e.g. auth-plugin AuthorizationByRole with a role the user has).",
                  "[LOAD_BALANCING]", f"username = {provider[0]}", f"password = {provider[1]}"]
    write_private_conf(path, lines)
    return {"path": path, "backup": backup, "provider_account": provider[0] if all(provider) else None}


def other_password_settings(conf_dir: Path, ours: Path) -> list[Path]:
    """Files that also set [OVIRT] password: with our password-file it would be a conflict"""
    found = []
    for path in config.config_files(conf_dir, config.RUN_DIR):
        if path == ours or not path.exists():
            continue
        parser = configparser.ConfigParser(interpolation=None)
        parser.read(str(path), encoding="utf-8")
        if parser.has_section("OVIRT") and parser["OVIRT"].get("password"):
            found.append(path)
    return found


def new_password() -> str:
    return secrets.token_urlsafe(32)
