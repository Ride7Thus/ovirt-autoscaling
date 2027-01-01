"""
What a VM of a group is launched with.

- LaunchSpec: the launch template version a group launches, as plain data for background tasks
- build_initialization: the initialization of the template, the version's laid over it, the VM
  name as host name, placeholders in custom_script filled in
- check_version: the checks of a new version (engine references, custom_script, disk size)
"""
import json
import re
import xml.etree.ElementTree as ElementTree
from dataclasses import dataclass, field

import yaml

from ovirt_autoscaling.db.schemas import LaunchTemplateData

PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*(?:\.[^\s{}]+)?)\s*\}\}")
# instance_token: lets the VM read its own metadata; api_url: where it reaches the API
PLACEHOLDERS = ("vm_name", "vm_id", "group", "instance_token", "api_url")
TAG_PREFIX = "tags."
# Windows computer names (NetBIOS) have at most 15 characters, and the VM name becomes one
SYSPREP_NAME_MAX = 15
# '<naming_template>-' + the last 6 characters of the instance row id
NAME_SUFFIX_LENGTH = 7
# Initialization fields of the template that are laid under the version's
TEMPLATE_INIT_FIELDS = ("custom_script", "user_name", "authorized_ssh_keys", "dns_servers", "dns_search", "timezone")


class InvalidVersion(ValueError):
    """The launch template version cannot launch VMs"""


@dataclass(frozen=True)
class LaunchSpec:
    """A launch template version, detached from the DB session"""
    launch_template_id: str
    version_number: int
    template_id: str
    cluster_id: str | None = None
    cpu: int | None = None
    memory_gb: int | None = None
    instance_type_id: str | None = None
    cpu_profile_id: str | None = None
    disk_size_gb: int | None = None
    vnic_profiles: tuple = ()
    placement: dict | None = None
    custom_properties: tuple = ()
    initialization: dict | None = None
    init_kind: str | None = None
    tags: dict = field(default_factory=dict)
    # ((nic, vNIC profile id), ...): the profiles of the group on its NICs (networks.py), part of vnic_profiles
    group_profiles: tuple = ()
    # the affinity groups of the affinity setting of the group (affinity.py), besides those of placement
    group_affinity: tuple = ()

    @classmethod
    def of(cls, version) -> "LaunchSpec":
        def text(value):
            return str(value) if value is not None else None

        return cls(
            launch_template_id=str(version.launch_template_id),
            version_number=version.version_number,
            template_id=str(version.template_id),
            cluster_id=text(version.cluster_id),
            cpu=version.cpu,
            memory_gb=version.memory_gb,
            instance_type_id=text(version.instance_type_id),
            cpu_profile_id=text(version.cpu_profile_id),
            disk_size_gb=version.disk_size_gb,
            vnic_profiles=tuple(version.vnic_profiles or ()),
            placement=version.placement or None,
            custom_properties=tuple(version.custom_properties or ()),
            initialization=version.initialization or None,
            init_kind=version.init_kind,
            tags=dict(version.tags or {}),
        )

    @property
    def label(self) -> str:
        return f"{self.launch_template_id} v{self.version_number}"


def instance_tags(version_tags: dict | None, group_tags: dict | None) -> dict:
    """Tags of an instance: the version's, a group tag with the same key wins (as in AWS)"""
    return {**(version_tags or {}), **(group_tags or {})}


# ---------------------------------------------------------------------------
# custom_script placeholders
# ---------------------------------------------------------------------------

def placeholders(script: str | None) -> set[str]:
    return set(PLACEHOLDER.findall(script or ""))


def uses_vm_id(script: str | None) -> bool:
    """{{ vm_id }} is known only once the VM exists: the script is set again before the first start"""
    return "vm_id" in placeholders(script)


def render(script: str, *, vm_name: str | None = None, vm_id: str | None = None, group: str | None = None,
           tags: dict | None = None, instance_token: str | None = None, api_url: str | None = None) -> str:
    """Fill in the placeholders whose value is known; a tag the instance does not have is empty"""
    values = {"vm_name": vm_name, "vm_id": vm_id, "group": group, "instance_token": instance_token,
              "api_url": api_url}

    def value(match):
        key = match.group(1)
        if key.startswith(TAG_PREFIX):
            return str((tags or {}).get(key[len(TAG_PREFIX):], ""))
        known = values.get(key)
        return match.group(0) if known is None else str(known)

    return PLACEHOLDER.sub(value, script)


# ---------------------------------------------------------------------------
# Initialization
# ---------------------------------------------------------------------------

def build_initialization(template_init: dict | None, version_init: dict | None, *, vm_name: str,
                         group: str, tags: dict, vm_id: str | None = None, instance_token: str | None = None,
                         api_url: str | None = None) -> dict | None:
    """
    The initialization a new VM is created with, or None for a template without one when the
    version has none either (the VM would get a payload it was not built for).

    The engine copies the template's initialization into the VM and lays the one given over
    it; fields not given (the root password, ...) stay the template's.
    """
    if template_init is None and not version_init:
        return None
    merged = {key: template_init[key] for key in TEMPLATE_INIT_FIELDS
              if template_init and template_init.get(key) is not None}
    merged.update({key: value for key, value in (version_init or {}).items() if value is not None})
    merged["host_name"] = vm_name
    # new SSH host keys unless the version says otherwise: a clone must not share the template's
    merged["regenerate_ssh_keys"] = merged.get("regenerate_ssh_keys", True)
    if merged.get("custom_script"):
        merged["custom_script"] = render(merged["custom_script"], vm_name=vm_name, vm_id=vm_id, group=group,
                                         tags=tags, instance_token=instance_token, api_url=api_url)
    return merged


def init_kind(os_type: str | None) -> str:
    """How the engine initializes a guest of the OS type: sysprep, ignition or cloud-init"""
    os_type = (os_type or "").lower()
    if os_type.startswith("windows"):
        return "sysprep"
    if any(name in os_type for name in ("rhcos", "coreos", "fcos")):
        return "ignition"
    return "cloud_init"


def check_custom_script(kind: str, script: str) -> None:
    """
    The script as the guest gets it (placeholders filled with samples) must be what the
    initialization of the OS reads: cloud-config YAML, an ignition config or sysprep XML
    """
    unknown = sorted(p for p in placeholders(script) if p not in PLACEHOLDERS and not p.startswith(TAG_PREFIX))
    if unknown:
        raise InvalidVersion(
            f"custom_script: unknown placeholder(s) {', '.join(unknown)}; "
            f"known: {', '.join(PLACEHOLDERS)}, tags.<key>"
        )
    tags = {p[len(TAG_PREFIX):]: "tag" for p in placeholders(script) if p.startswith(TAG_PREFIX)}
    sample = render(script, vm_name="vm-abc123", vm_id="00000000-0000-0000-0000-000000000000", group="group",
                    tags=tags, instance_token="token", api_url="https://engine.example/ovirt-autoscaling-api")
    if kind == "cloud_init":
        try:
            loaded = yaml.safe_load(sample)
        except yaml.YAMLError as e:
            raise InvalidVersion(f"custom_script is not valid YAML (cloud-config): {e}") from None
        if loaded is not None and not isinstance(loaded, dict):
            raise InvalidVersion("custom_script must be cloud-config: a YAML mapping")
    elif kind == "ignition":
        try:
            loaded = json.loads(sample)
        except ValueError as e:
            raise InvalidVersion(f"custom_script is not valid JSON (ignition config): {e}") from None
        if not isinstance(loaded, dict):
            raise InvalidVersion("custom_script must be an ignition config: a JSON object")
        files = (loaded.get("storage") or {}).get("files") or []
        if any(isinstance(f, dict) and f.get("path") == "/etc/hostname" for f in files):
            raise InvalidVersion(
                "custom_script must not write /etc/hostname: the engine writes the VM name there"
            )
    elif kind == "sysprep":
        try:
            ElementTree.fromstring(sample)
        except ElementTree.ParseError as e:
            raise InvalidVersion(f"custom_script is not valid XML (sysprep answer file): {e}") from None


def check_naming_template(kind: str | None, naming_template: str) -> None:
    """With sysprep the VM name becomes the Windows computer name"""
    if kind == "sysprep" and len(naming_template) + NAME_SUFFIX_LENGTH > SYSPREP_NAME_MAX:
        longest = SYSPREP_NAME_MAX - NAME_SUFFIX_LENGTH
        raise InvalidVersion(
            f"The launch template version uses sysprep: VM names are Windows computer names of at most "
            f"{SYSPREP_NAME_MAX} characters, so naming_template may have at most {longest} "
            f"('{naming_template}' has {len(naming_template)})"
        )


async def check_version(ovirt, version: LaunchTemplateData) -> tuple[str | None, list[str]]:
    """
    Checks a new version against the engine. Returns its init kind (None without any
    initialization) and warnings; raises InvalidVersion.
    """
    missing = await ovirt.missing_references(version)
    if missing:
        raise InvalidVersion(f"Not found in the engine: {', '.join(missing)}")
    specs = await ovirt.get_template_specs(version.template_id, fresh=True)

    if version.disk_size_gb and specs.get("disk_gb") and version.disk_size_gb < specs["disk_gb"]:
        raise InvalidVersion(
            f"disk_size_gb {version.disk_size_gb} is smaller than the boot disk of the template "
            f"({specs['disk_gb']:g} GiB): disks only grow"
        )

    init = version.initialization
    if specs.get("init") is None and init is None:
        return None, []
    kind = init_kind(specs.get("os_type"))
    warnings = []
    script = init.custom_script if init and init.custom_script is not None else (specs.get("init") or {}).get(
        "custom_script")
    if script:
        check_custom_script(kind, script)
    for nic in (init.nic_configurations or []) if init else []:
        if nic.boot_protocol == "static":
            warnings.append(
                f"NIC {nic.name} has the static address {nic.address}: every VM launched from this "
                f"version gets it, so only a group of one VM can use it"
            )
    return kind, warnings
