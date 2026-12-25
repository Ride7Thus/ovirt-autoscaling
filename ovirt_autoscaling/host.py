"""
The host `ovirt-autoscaling-setup` prepares.

Installed from the -podman or -docker package, the setup runs in the service image with the
root of the host mounted at OVIRT_AUTOSCALING_HOST_ROOT (/host): files of the host (engine
configuration, pg_hba.conf, /etc/group) are read there, and its commands (psql as postgres,
ovirt-register-sso-client-tool) run through chroot. Without the variable this is the host.
"""
import os
from pathlib import Path

HOST_ROOT_ENV = "OVIRT_AUTOSCALING_HOST_ROOT"


def root() -> str:
    return os.environ.get(HOST_ROOT_ENV, "").rstrip("/")


def path(host_path: str | Path) -> Path:
    """Where a path of the host is seen from here"""
    prefix = root()
    return Path(prefix + str(host_path)) if prefix else Path(host_path)


def command(argv: list[str]) -> list[str]:
    """argv run on the host"""
    prefix = root()
    return ["chroot", prefix, *argv] if prefix else list(argv)


def _field(database: str, name: str, index: int) -> int | None:
    try:
        lines = path(database).read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    for line in lines:
        fields = line.split(":")
        if len(fields) > index and fields[0] == name:
            try:
                return int(fields[index])
            except ValueError:
                return None
    return None


def group_id(name: str) -> int | None:
    """The gid of a group of the host (from its /etc/group, also when run in a container)"""
    return _field("/etc/group", name, 2)


def user_ids(name: str) -> tuple[int, int] | None:
    """(uid, gid) of a user of the host"""
    uid, gid = _field("/etc/passwd", name, 2), _field("/etc/passwd", name, 3)
    return None if uid is None or gid is None else (uid, gid)
