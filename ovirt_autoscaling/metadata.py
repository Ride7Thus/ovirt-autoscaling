"""
The metadata of an instance, as the instance gets it (GET /v2/instances/{id}/metadata).

The tree repeats the paths of the AWS instance metadata service, so the scripts of a VM move by
changing the source:

    autoscaling/target-lifecycle-state   meta-data/autoscaling/target-lifecycle-state
    spot/instance-action, spot/termination-time
                                         meta-data/spot/... (the termination warning)
    events/recommendations/rebalance     meta-data/events/recommendations/rebalance
    tags                                 meta-data/tags/instance/ (aws:autoscaling:groupName and the
                                         tags of the instance)

plus what AWS gives elsewhere: lifecycle (the API, the instance token and the lifecycle actions
the instance waits for) and, for cloud-init guests whose launch template version has the
lifecycle helper, "cloud-init": the part that installs it. On a hypervisor,
ovirt-ovn-metadata-agent-autoscaling passes the tree on as vendor_data2.json["autoscaling"] (the
agent applies "cloud-init" as vendor data 2) and as the EC2 branches above.

The tree is built from the database only: reading it costs no call to oVirt.
"""
import base64
import json
from datetime import datetime, timezone
from importlib import resources

from ovirt_autoscaling import lifecycle

# AWS target lifecycle states
TARGET_IN_SERVICE = "InService"
TARGET_STANDBY = "Standby"
TARGET_TERMINATED = "Terminated"
TARGET_DETACHED = "Detached"

GROUP_NAME_TAG = "aws:autoscaling:groupName"

HELPER = "ovirt-asg-helper"
HELPER_PATH = "/usr/local/libexec/ovirt-asg-helper"
HELPER_CONF = "/etc/ovirt-autoscaling/helper.conf"
HELPER_CA = "/etc/ovirt-autoscaling/api-ca.pem"
HOOK_DIRS = ("launching", "termination-warning", "rebalance", "terminating")
# Guests whose metadata installs the helper: cloud-init (and templates without an init kind)
HELPER_INIT_KINDS = (None, "cloud_init")


def iso(value: datetime | None) -> str | None:
    """Like AWS: 2026-12-25T10:00:00Z"""
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def target_lifecycle_state(inst) -> str:
    """What the instance is heading for, like meta-data/autoscaling/target-lifecycle-state of AWS"""
    state = inst.lifecycle_state
    if state in (lifecycle.ENTERING_STANDBY, lifecycle.STANDBY):
        return TARGET_STANDBY
    if state == lifecycle.DETACHING:
        return TARGET_DETACHED
    if (inst.status in (lifecycle.TERMINATING_STATUS, lifecycle.FAILED_STATUS)
            or state == lifecycle.TERMINATION_NOTICE or state.startswith(lifecycle.TERMINATING)):
        return TARGET_TERMINATED
    return TARGET_IN_SERVICE


def instance_tags(group, version) -> dict:
    """The tags of the launch template version and of the group (the group wins), with the group name"""
    tags = dict((version.tags if version is not None else None) or {})
    tags.update(group.tags or {})
    tags[GROUP_NAME_TAG] = group.name
    return tags


def helper_wanted(version) -> bool:
    return version is not None and version.lifecycle_helper and version.init_kind in HELPER_INIT_KINDS


def build(inst, group, version, actions, api_url: str | None, ca_pem: str | None = None) -> dict:
    """
    The tree of the instance. actions: its open lifecycle actions, each with for_instance (its
    hook has no notification target: nobody but the instance completes it).
    """
    target = target_lifecycle_state(inst)
    vm_id = str(inst.instance_id)
    tree = {
        "autoscaling": {"group-name": group.name, "target-lifecycle-state": target},
        "tags": instance_tags(group, version),
        "lifecycle": {
            "api-url": api_url,
            "vm-id": vm_id,
            "instance-token": inst.instance_token,
            "complete-url": f"{api_url}/v2/instances/{vm_id}/complete-lifecycle-action" if api_url else None,
            "actions": [
                {
                    "id": str(action.id),
                    "lifecycle-hook-name": action.lifecycle_hook_name,
                    "lifecycle-transition": action.transition,
                    "expires-at": iso(action.expires_at),
                    "for-instance": for_instance,
                }
                for action, for_instance in actions
            ],
        },
    }
    if target == TARGET_TERMINATED and inst.termination_time is not None:
        time = iso(inst.termination_time)
        tree["spot"] = {"instance-action": {"action": "terminate", "time": time}, "termination-time": time}
    if inst.rebalance_recommended_at is not None:
        tree["events"] = {"recommendations": {"rebalance": {"noticeTime": iso(inst.rebalance_recommended_at)}}}
    if helper_wanted(version):
        tree["cloud-init"] = helper_cloud_init(api_url, vm_id, inst.instance_token, ca_pem)
    return tree


def helper_source() -> str:
    return resources.files("ovirt_autoscaling.guest").joinpath("ovirt_asg_helper.py").read_text(encoding="utf-8")


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


SERVICE_UNIT = """\
[Unit]
Description=ovirt-autoscaling lifecycle helper: one look at the metadata of the instance
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
# cloud-init runs on python3 (platform-python on EL8); $$: a $ for sh, not for systemd
ExecStart=/bin/sh -c 'exec "$$(command -v python3 || echo /usr/libexec/platform-python)" {path}'
"""

TIMER_UNIT = """\
[Unit]
Description=ovirt-autoscaling lifecycle helper every 5 seconds

[Timer]
OnBootSec=10s
OnUnitActiveSec=5s
AccuracySec=1s

[Install]
WantedBy=timers.target
"""


def helper_config(api_url: str | None, vm_id: str, token: str | None, ca: bool) -> str:
    lines = [
        "# The lifecycle helper of ovirt-autoscaling (written by the vendor data of the instance).",
        "[helper]",
        "# imds: vendor_data2.json of the metadata service; api: the API of ovirt-autoscaling",
        "# with the instance token (also the fallback when the metadata service has no answer)",
        "source = imds",
        "imds-url = http://169.254.169.254/openstack/latest/vendor_data2.json",
        f"api-url = {api_url or ''}",
        f"vm-id = {vm_id}",
        f"instance-token = {token or ''}",
        f"ca-file = {HELPER_CA if ca else ''}",
        "# complete the lifecycle actions of hooks without a notification target after the",
        "# scripts of hooks.d/launching or hooks.d/terminating (ABANDON when one fails)",
        "complete = true",
        "",
    ]
    return "\n".join(lines)


def helper_cloud_init(api_url: str | None, vm_id: str, token: str | None, ca_pem: str | None = None) -> str:
    """A #cloud-config part that installs the helper and starts its timer (once per instance)"""
    files = [
        {"path": HELPER_PATH, "permissions": "0755", "encoding": "b64", "content": _b64(helper_source())},
        {"path": f"/etc/systemd/system/{HELPER}.service", "permissions": "0644",
         "content": SERVICE_UNIT.format(path=HELPER_PATH)},
        {"path": f"/etc/systemd/system/{HELPER}.timer", "permissions": "0644", "content": TIMER_UNIT},
        {"path": HELPER_CONF, "permissions": "0600", "content": helper_config(api_url, vm_id, token, bool(ca_pem))},
    ]
    if ca_pem:
        files.append({"path": HELPER_CA, "permissions": "0644", "content": ca_pem})
    commands = [["mkdir", "-p", *[f"/etc/ovirt-autoscaling/hooks.d/{d}" for d in HOOK_DIRS]],
                ["systemctl", "daemon-reload"],
                ["systemctl", "enable", "--now", f"{HELPER}.timer"]]
    # JSON is YAML: no YAML library needed, and nothing is left to quoting
    return "#cloud-config\n" + json.dumps({"write_files": files, "runcmd": commands}, indent=1) + "\n"
