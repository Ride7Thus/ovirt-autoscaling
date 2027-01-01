import uuid
from datetime import datetime
from typing import Annotated, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# cpu / ram come from the metrics source (Prometheus or DWH)
MetricName = Literal["cpu", "ram"]
# '>' / '>=' rules scale up, '<' / '<=' rules scale down
ComparisonOperator = Literal[">", ">=", "<", "<="]
# Removal requested via API: delete once idle / right away
TerminationMode = Literal["drain", "immediate"]
# metrics: the scaling rules change desired_capacity; manual: only the API does
ScalingMode = Literal["manual", "metrics"]


TagKey = Annotated[str, Field(min_length=1, max_length=128)]
TagValue = Annotated[str, Field(max_length=256)]
Tags = dict[TagKey, TagValue]

# The version of a launch template a group launches: a number, the default or the latest one
DEFAULT_VERSION = "$Default"
LATEST_VERSION = "$Latest"
VersionRef = Annotated[str, Field(
    pattern=r"^(\$Default|\$Latest|[1-9][0-9]{0,8})$",
    description="A version number, '$Default' or '$Latest'",
)]
# How the guest is initialized; it follows from the OS type of the template
InitKind = Literal["cloud_init", "ignition", "sysprep"]
LaunchName = Annotated[str, Field(min_length=1, max_length=128)]
Description = Annotated[str, Field(max_length=255)]


def check_min_max(min_size: Optional[int], max_size: Optional[int]) -> None:
    if min_size is not None and max_size is not None and min_size > max_size:
        raise ValueError(f"min_size ({min_size}) must not exceed max_size ({max_size})")


# The VM learns of the warning through its metadata within about a minute (stage 11), so a
# shorter warning is not given; 0 turns it off
MIN_TERMINATION_NOTICE = 60
MAX_TERMINATION_NOTICE = 3600


def check_termination_notice(seconds: Optional[int]) -> None:
    if seconds and not MIN_TERMINATION_NOTICE <= seconds <= MAX_TERMINATION_NOTICE:
        raise ValueError(f"termination_notice_seconds must be 0 (no warning) or within "
                         f"[{MIN_TERMINATION_NOTICE}, {MAX_TERMINATION_NOTICE}]")


TerminationNotice = Annotated[int, Field(
    ge=0, le=MAX_TERMINATION_NOTICE,
    description=f"Seconds between the termination warning and the termination: 0 (no warning) or "
                f"{MIN_TERMINATION_NOTICE}..{MAX_TERMINATION_NOTICE}",
)]
LifecycleState = Literal["Pending", "Pending:Wait", "InService", "InService:TerminationNotice", "Terminating",
                         "Terminating:Wait", "Terminating:Proceed", "EnteringStandby", "Standby", "Detaching"]
# ovirt: the status of the VM; lb: also the members of the load balancer pools
HealthCheckType = Literal["ovirt", "lb"]
HealthStatus = Literal["Healthy", "Unhealthy"]
MAX_GRACE_PERIOD = 7200


class InstanceMaintenancePolicy(BaseModel):
    """
    Like the AWS instance maintenance policy, for every replacement of an instance (unhealthy,
    set-health Unhealthy): above 100 % maximum a replacement is launched and in service before
    the instance it replaces is terminated; otherwise the instance is terminated first, at most
    as many at a time as keep the minimum in service (always at least one).
    """
    min_healthy_percentage: int = Field(ge=0, le=100, description="% of desired_capacity that stays in service")
    max_healthy_percentage: int = Field(ge=100, le=200, description="% of desired_capacity that may run at a time")

    @model_validator(mode="after")
    def _check_range(self):
        if self.min_healthy_percentage == 100 and self.max_healthy_percentage == 100:
            raise ValueError("min_healthy_percentage and max_healthy_percentage cannot both be 100: "
                             "nothing could be replaced")
        if self.max_healthy_percentage - self.min_healthy_percentage > 100:
            raise ValueError("max_healthy_percentage may exceed min_healthy_percentage by at most 100")
        return self


# Like AWS: an instance may serve between one day and one year before it is replaced
MIN_INSTANCE_LIFETIME = 86400
MAX_INSTANCE_LIFETIME = 31536000
InstanceLifetime = Annotated[int, Field(
    ge=0, le=MAX_INSTANCE_LIFETIME,
    description=f"Seconds an instance may serve before it is replaced: 0 or null (no limit) or "
                f"{MIN_INSTANCE_LIFETIME}..{MAX_INSTANCE_LIFETIME}",
)]


def check_instance_lifetime(seconds: Optional[int]) -> None:
    if seconds and seconds < MIN_INSTANCE_LIFETIME:
        raise ValueError(f"max_instance_lifetime must be 0 (no limit) or within "
                         f"[{MIN_INSTANCE_LIFETIME}, {MAX_INSTANCE_LIFETIME}]")


# ----------------------------
# Instance refresh
# ----------------------------

RefreshStatus = Literal["Pending", "InProgress", "Successful", "Failed", "Cancelling", "Cancelled",
                        "RollbackInProgress", "RollbackSuccessful", "RollbackFailed"]
# What happens to the instances protected from scale in: replaced too, left as they are, or
# the refresh waits until their protection is removed
ProtectedInstances = Literal["Refresh", "Ignore", "Wait"]
MAX_WARMUP = 7200
MAX_CHECKPOINT_DELAY = 172800


class DesiredConfiguration(BaseModel):
    """The launch template version the group launches from the start of the refresh"""
    launch_template_id: uuid.UUID
    launch_template_version: VersionRef = DEFAULT_VERSION


class RefreshPreferences(BaseModel):
    """Like the preferences of an AWS instance refresh"""
    min_healthy_percentage: Optional[int] = Field(
        default=None, ge=0, le=100,
        description="% of desired_capacity that stays in service; default: the instance maintenance policy "
                    "of the group, or 90",
    )
    max_healthy_percentage: Optional[int] = Field(
        default=None, ge=100, le=200,
        description="% of desired_capacity that may run at a time (above 100: new instances are launched "
                    "before the old ones are terminated); default: the instance maintenance policy, or 100",
    )
    instance_warmup: Optional[int] = Field(
        default=None, ge=0, le=MAX_WARMUP,
        description="Seconds a new instance is in service before it counts as healthy; "
                    "default: health_check_grace_period of the group",
    )
    skip_matching: bool = Field(
        default=False, description="Instances already of the desired launch template version are not replaced"
    )
    checkpoint_percentages: Optional[list[int]] = Field(
        default=None, description="Ascending percentages of replaced instances to wait at; the last one is 100"
    )
    checkpoint_delay: int = Field(default=3600, ge=0, le=MAX_CHECKPOINT_DELAY,
                                  description="Seconds to wait at a checkpoint")
    auto_rollback: bool = Field(
        default=False, description="If the refresh fails, the previous configuration is restored and the "
                                   "replaced instances are replaced back (needs desired_configuration)"
    )
    scale_in_protected_instances: ProtectedInstances = Field(
        default="Ignore", description="Refresh: replaced too; Ignore: left as they are; Wait: the refresh waits "
                                      "until their protection is removed. Standby instances are always left."
    )

    @model_validator(mode="after")
    def _check(self):
        # with only one of them given, the pair is checked with the default of the group (API)
        if self.min_healthy_percentage is not None and self.max_healthy_percentage is not None:
            InstanceMaintenancePolicy(min_healthy_percentage=self.min_healthy_percentage,
                                      max_healthy_percentage=self.max_healthy_percentage)
        checkpoints = self.checkpoint_percentages
        if checkpoints is not None:
            if not checkpoints:
                raise ValueError("checkpoint_percentages must not be empty")
            if any(not 1 <= c <= 100 for c in checkpoints) or any(a >= b for a, b in zip(checkpoints, checkpoints[1:])):
                raise ValueError("checkpoint_percentages must be ascending, within [1, 100]")
            if checkpoints[-1] != 100:
                raise ValueError("The last of checkpoint_percentages must be 100")
        return self


class InstanceRefreshCreate(BaseModel):
    """Like AWS StartInstanceRefresh"""
    desired_configuration: Optional[DesiredConfiguration] = Field(
        default=None, description="Set on the group at the start; null: the instances are replaced by the "
                                  "current configuration of the group"
    )
    preferences: RefreshPreferences = Field(default_factory=RefreshPreferences)

    @model_validator(mode="after")
    def _check(self):
        if self.preferences.auto_rollback and self.desired_configuration is None:
            raise ValueError("auto_rollback needs desired_configuration: there is nothing to roll back to")
        return self


class RefreshPreferencesResponse(BaseModel):
    """The preferences of a refresh with the defaults resolved"""
    min_healthy_percentage: int
    max_healthy_percentage: int
    instance_warmup: int
    skip_matching: bool
    checkpoint_percentages: Optional[list[int]] = None
    checkpoint_delay: int
    auto_rollback: bool
    scale_in_protected_instances: ProtectedInstances


class InstanceRefreshResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    status: RefreshStatus
    status_reason: Optional[str] = None
    start_time: Optional[datetime] = Field(default=None, description="When the instances to replace were chosen")
    end_time: Optional[datetime] = None
    percentage_complete: int = Field(description="% of the instances to replace that were replaced")
    instances_to_update: int = Field(description="Instances still to replace")
    checkpoint_until: Optional[datetime] = Field(default=None, description="Waiting at a checkpoint until then")
    desired_configuration: Optional[DesiredConfiguration] = None
    rollback_configuration: Optional[DesiredConfiguration] = Field(
        default=None, description="The configuration of the group before the refresh: what a rollback restores"
    )
    preferences: RefreshPreferencesResponse
    created_at: datetime
    updated_at: datetime


# ----------------------------
# Launch templates
# ----------------------------

class NicConfiguration(BaseModel):
    """Network of a guest NIC set by cloud-init / sysprep"""
    name: str = Field(min_length=1, description="NIC name in the guest, e.g. eth0")
    boot_protocol: Literal["dhcp", "static", "none"] = "dhcp"
    address: Optional[str] = None
    netmask: Optional[str] = None
    gateway: Optional[str] = None
    on_boot: bool = True

    @model_validator(mode="after")
    def _static_needs_address(self):
        if self.boot_protocol == "static" and not (self.address and self.netmask):
            raise ValueError(f"NIC {self.name}: a static configuration needs address and netmask")
        return self


class Initialization(BaseModel):
    """
    Laid over the initialization of the template: the fields given replace the template's, the
    others stay. The VM name always becomes the host name. custom_script is cloud-init
    cloud-config (YAML), an ignition config (JSON) or a sysprep answer file (XML), as the OS of
    the template needs; it may use {{ vm_name }}, {{ vm_id }}, {{ group }} and {{ tags.<key> }}.
    """
    custom_script: Optional[str] = Field(default=None, max_length=65536)
    user_name: Optional[str] = None
    authorized_ssh_keys: Optional[str] = None
    dns_servers: Optional[str] = Field(default=None, description="Separated by spaces")
    dns_search: Optional[str] = Field(default=None, description="Separated by spaces")
    timezone: Optional[str] = None
    regenerate_ssh_keys: Optional[bool] = Field(default=None, description="True when not given")
    nic_configurations: Optional[list[NicConfiguration]] = None


class VnicProfileAssignment(BaseModel):
    """The vNIC profile of a VM NIC; a NIC the template does not have is added"""
    nic: str = Field(min_length=1, description="NIC name in oVirt, e.g. nic1")
    vnic_profile_id: uuid.UUID


class Placement(BaseModel):
    affinity: Optional[Literal["migratable", "user_migratable", "pinned"]] = None
    host_ids: list[uuid.UUID] = Field(default_factory=list, description="Hosts the VM may run on")
    affinity_group_ids: list[uuid.UUID] = Field(
        default_factory=list, description="Affinity groups of the cluster the VM is added to"
    )
    affinity_label_ids: list[uuid.UUID] = Field(default_factory=list, description="Affinity labels of the VM")


class CustomProperty(BaseModel):
    name: str = Field(min_length=1)
    value: str


class LaunchTemplateData(BaseModel):
    """What a VM is started with, like the data of an EC2 launch template version"""
    description: Optional[Description] = None
    template_id: uuid.UUID = Field(description="The oVirt template the VM is cloned from")
    cluster_id: Optional[uuid.UUID] = Field(default=None, description="The template's cluster when not given")
    cpu: Optional[int] = Field(default=None, gt=0, description="vCPUs instead of the template's")
    memory_gb: Optional[int] = Field(default=None, gt=0, description="GiB of RAM instead of the template's")
    instance_type_id: Optional[uuid.UUID] = Field(
        default=None, description="Sizes the VM; not together with cpu / memory_gb"
    )
    cpu_profile_id: Optional[uuid.UUID] = None
    disk_size_gb: Optional[int] = Field(
        default=None, gt=0, description="The boot disk is grown to this size before the first start"
    )
    vnic_profiles: list[VnicProfileAssignment] = Field(default_factory=list)
    placement: Optional[Placement] = None
    custom_properties: list[CustomProperty] = Field(default_factory=list)
    initialization: Optional[Initialization] = None
    tags: Tags = Field(
        default_factory=dict, description="Tags of the instances; a group tag with the same key wins"
    )
    lifecycle_helper: bool = Field(
        default=True,
        description="Guests with cloud-init get the lifecycle helper (ovirt-asg-helper) through their metadata "
                    "(vendor_data2.json of ovirt-ovn-metadata-agent): it runs the scripts of "
                    "/etc/ovirt-autoscaling/hooks.d on the termination warning, a rebalance recommendation "
                    "and lifecycle actions",
    )

    @model_validator(mode="after")
    def _check(self):
        if self.instance_type_id and (self.cpu or self.memory_gb):
            raise ValueError("cpu / memory_gb cannot be set together with instance_type_id")
        nics = [assignment.nic for assignment in self.vnic_profiles]
        if len(set(nics)) != len(nics):
            raise ValueError("vnic_profiles: every NIC may be given once")
        return self


class LaunchTemplateVersionResponse(LaunchTemplateData):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    launch_template_id: uuid.UUID
    version_number: int
    init_kind: Optional[InitKind] = Field(default=None, description="From the OS type of the template")
    created_at: datetime


class LaunchTemplateResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    name: str
    description: Optional[str] = None
    default_version: int
    latest_version: int
    created_at: datetime
    updated_at: datetime


class ScalingRuleBase(BaseModel):
    metric_name: str
    comparison_operator: str
    adjustment_type: str
    adjustment_value: int
    evaluation_period: int
    threshold: float
    scaling_rule_type: str


class ScalingRuleCreate(ScalingRuleBase):
    metric_name: MetricName
    comparison_operator: ComparisonOperator
    # Kept from 1.x, not used by the controller (the API v2 does not show them)
    adjustment_type: str = "absolute"
    scaling_rule_type: str = "step"
    adjustment_value: int = Field(gt=0)
    evaluation_period: int = Field(gt=0, description="Minutes")
    threshold: float = Field(gt=0, le=100, description="Percent")
    autoscaling_group_id: uuid.UUID


class ScalingRuleUpdate(BaseModel):
    metric_name: Optional[MetricName] = None
    comparison_operator: Optional[ComparisonOperator] = None
    adjustment_type: Optional[str] = None
    adjustment_value: Optional[int] = Field(default=None, gt=0)
    evaluation_period: Optional[int] = Field(default=None, gt=0)
    threshold: Optional[float] = Field(default=None, gt=0, le=100)
    scaling_rule_type: Optional[str] = None
    autoscaling_group_id: Optional[uuid.UUID] = None


class ScalingRuleResponse(ScalingRuleBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    created_at: datetime
    updated_at: datetime
    autoscaling_group_id: uuid.UUID


class NetworkInterface(BaseModel):
    """A NIC of the VMs of a group on a network of the group, like the subnets and security groups in AWS"""
    nic: str = Field(min_length=1, max_length=50, description="NIC name of the template or launch template "
                                                              "version, e.g. nic1")
    network_id: uuid.UUID = Field(description="An engine network of the cluster the VMs are launched in")
    security_group_ids: Optional[list[uuid.UUID]] = Field(
        default=None, min_length=1,
        description="Security groups of ovirt-provider-ovn for the ports of the NIC (an external network with "
                    "port security); null: the default of the provider",
    )

    @model_validator(mode="after")
    def _check(self):
        if self.security_group_ids is not None and len(set(self.security_group_ids)) != len(self.security_group_ids):
            raise ValueError("security_group_ids: every security group may be given once")
        return self


def check_network_interfaces(interfaces: list | None) -> None:
    nics = [interface.nic for interface in interfaces or []]
    if len(set(nics)) != len(nics):
        raise ValueError("network_interfaces: every NIC may be given once")


class GroupAffinity(BaseModel):
    """
    The affinity group of the VMs of a group, like a placement group in AWS: one the service
    makes and keeps (rule), or existing ones of the cluster (affinity_group_ids)
    """
    rule: Optional[Literal["spread", "together"]] = Field(
        default=None, description="The service makes the affinity group asg-<group>. spread: the VMs run on "
                                  "different hosts; together: on the same host"
    )
    enforcing: bool = Field(
        default=False, description="With rule. False: a VM starts anyway when no host satisfies the rule; True: it "
                                   "waits (Pending) for a host that does"
    )
    affinity_group_ids: list[uuid.UUID] = Field(
        default_factory=list, description="Existing affinity groups of the cluster the VMs are launched in: the "
                                          "service only adds and removes the VMs of the group"
    )

    @model_validator(mode="after")
    def _check(self):
        if (self.rule is None) == (not self.affinity_group_ids):
            raise ValueError("affinity: either rule or affinity_group_ids")
        if self.enforcing and self.rule is None:
            raise ValueError("affinity: enforcing goes with rule; an existing affinity group has its own")
        if len(set(self.affinity_group_ids)) != len(self.affinity_group_ids):
            raise ValueError("affinity_group_ids: every affinity group may be given once")
        return self


ProcessName = Literal["HealthCheck", "ReplaceUnhealthy"]
SuspensionReason = Annotated[str, Field(max_length=255)]


class SuspendProcess(BaseModel):
    """A process of a group that is suspended from its creation on"""
    process: ProcessName
    reason: Optional[SuspensionReason] = None


class SuspendedProcess(SuspendProcess):
    """A process of a group the controller does not run (AWS SuspendedProcess)"""
    suspended_at: datetime


class AutoScalingGroupBase(BaseModel):
    name: str
    launch_template_id: uuid.UUID
    launch_template_version: VersionRef = DEFAULT_VERSION
    cluster_configuration_profile_id: uuid.UUID
    min_size: int
    max_size: int
    desired_capacity: int
    naming_template: str
    scaling_mode: ScalingMode = "metrics"
    tags: Tags = Field(default_factory=dict)
    soft_scale_down_enabled: bool = True
    termination_notice_seconds: TerminationNotice = 120
    new_instances_protected_from_scale_in: bool = Field(
        default=False, description="New instances are protected from scale in (they can still be removed via the API)"
    )
    health_check_type: HealthCheckType = Field(
        default="ovirt", description="ovirt: the status of the VM; lb: also the members of its load balancer pools"
    )
    health_check_grace_period: int = Field(
        default=300, ge=0, le=MAX_GRACE_PERIOD,
        description="Seconds after an instance went in service before its health is checked"
    )
    instance_maintenance_policy: Optional[InstanceMaintenancePolicy] = Field(
        default=None, description="null: an unhealthy instance is terminated first, all at once"
    )
    max_instance_lifetime: Optional[InstanceLifetime] = None
    network_interfaces: list[NetworkInterface] = Field(
        default_factory=list,
        description="The service makes a vNIC profile asg-<group>-<nic> per NIC on its network, with its security "
                    "groups, and new VMs get it instead of the vNIC profile of the launch template. Security "
                    "groups changed here apply to the running VMs at once; VMs on a former network are replaced "
                    "by an instance refresh",
    )
    affinity: Optional[GroupAffinity] = Field(
        default=None, description="The affinity group of the VMs; a change applies to the running VMs at once. "
                                  "null: none (those of the launch template stay)"
    )


class AutoScalingGroupCreate(AutoScalingGroupBase):
    name: str = Field(min_length=1, max_length=255, description="Unique among the groups")
    naming_template: str = Field(min_length=1)
    min_size: int = Field(ge=0)
    max_size: int = Field(ge=0)
    # Clamped into [min_size, max_size] by the controller
    desired_capacity: int = Field(ge=0)
    suspended_processes: list[SuspendProcess] = Field(
        default_factory=list, description="Processes suspended from the start, like suspend-processes right after "
                                          "the creation but without a moment in between"
    )

    @field_validator("suspended_processes")
    @classmethod
    def _each_process_once(cls, value):
        if len({p.process for p in value}) != len(value):
            raise ValueError("every process may be given once")
        return value

    @model_validator(mode="after")
    def _check_sizes(self):
        check_min_max(self.min_size, self.max_size)
        check_termination_notice(self.termination_notice_seconds)
        check_instance_lifetime(self.max_instance_lifetime)
        check_network_interfaces(self.network_interfaces)
        self.max_instance_lifetime = self.max_instance_lifetime or None
        return self


class AutoScalingGroupUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=255, description="Unique among the groups")
    launch_template_id: Optional[uuid.UUID] = None
    launch_template_version: Optional[VersionRef] = None
    cluster_configuration_profile_id: Optional[uuid.UUID] = None
    min_size: Optional[int] = Field(default=None, ge=0)
    max_size: Optional[int] = Field(default=None, ge=0)
    desired_capacity: Optional[int] = Field(default=None, ge=0)
    naming_template: Optional[str] = Field(default=None, min_length=1)
    scaling_mode: Optional[ScalingMode] = None
    tags: Optional[Tags] = None
    soft_scale_down_enabled: Optional[bool] = None
    termination_notice_seconds: Optional[TerminationNotice] = None
    new_instances_protected_from_scale_in: Optional[bool] = None
    health_check_type: Optional[HealthCheckType] = None
    health_check_grace_period: Optional[int] = Field(default=None, ge=0, le=MAX_GRACE_PERIOD)
    instance_maintenance_policy: Optional[InstanceMaintenancePolicy] = Field(
        default=None, description="null removes the policy"
    )
    max_instance_lifetime: Optional[InstanceLifetime] = Field(default=None, description="0 or null: no limit")
    network_interfaces: Optional[list[NetworkInterface]] = Field(
        default=None, description="All of them ([]: none; the vNIC profiles of the launch template again)"
    )
    affinity: Optional[GroupAffinity] = Field(
        default=None, description="null: the VMs leave the affinity groups of this setting, and the one the "
                                  "service made is removed"
    )

    @model_validator(mode="after")
    def _check_sizes(self):
        check_min_max(self.min_size, self.max_size)
        check_termination_notice(self.termination_notice_seconds)
        check_instance_lifetime(self.max_instance_lifetime)
        check_network_interfaces(self.network_interfaces)
        return self


class AutoScalingGroupResponse(AutoScalingGroupBase):
    model_config = ConfigDict(from_attributes=True)

    @field_validator("network_interfaces", "suspended_processes", mode="before")
    @classmethod
    def _none_as_empty(cls, value):
        return value or []

    suspended_processes: list[SuspendedProcess] = Field(
        default_factory=list, description="The processes that are suspended (suspend-processes)"
    )
    id: uuid.UUID
    marked_for_deletion: bool = False
    created_at: datetime
    updated_at: datetime


class SetDesiredCapacity(BaseModel):
    """Like AWS SetDesiredCapacity"""
    desired_capacity: int = Field(ge=0, description="Within [min_size, max_size]")
    honor_cooldown: bool = Field(
        default=False, description="Refuse (409) while the group is in its scaling cooldown"
    )


class InstanceBase(BaseModel):
    instance_id: uuid.UUID
    status: str
    provisioned: bool = False
    autoscaling_group_id: Optional[uuid.UUID] = None
    # The launch template version the VM was created with
    launch_template_id: Optional[uuid.UUID] = None
    launch_template_version: Optional[int] = None
    lifecycle_state: LifecycleState = "Pending"
    protected_from_scale_in: bool = False
    health_status: HealthStatus = "Healthy"


class InstanceCreate(InstanceBase):
    instance_token: Optional[str] = None
    replacement_of: Optional[uuid.UUID] = None
    vnic_profile_ids: Optional[dict[str, str]] = None
    disk_ids: Optional[list[str]] = None
    affinity_group_ids: Optional[list[str]] = None


class InstanceUpdate(BaseModel):
    instance_id: Optional[uuid.UUID] = None
    status: Optional[str] = None
    provisioned: Optional[bool] = None
    provisioned_at: Optional[datetime] = None
    autoscaling_group_id: Optional[uuid.UUID] = None
    lifecycle_state: Optional[LifecycleState] = None
    termination_time: Optional[datetime] = None
    protected_from_scale_in: Optional[bool] = None


class InstanceResponse(InstanceBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    provisioned_at: Optional[datetime] = None
    termination_requested: Optional[TerminationMode] = Field(
        default=None, description="Removal requested via the API: 'drain' (gracefully) or 'immediate' (force)"
    )
    termination_time: Optional[datetime] = Field(
        default=None, description="InService:TerminationNotice: when the termination starts"
    )
    health_status_reason: Optional[str] = Field(default=None, description="Why the instance is unhealthy")
    health_status_source: Optional[Literal["health_check", "api"]] = Field(
        default=None, description="Who marked it unhealthy. While ReplaceUnhealthy is suspended, the mark of a health "
                                  "check goes away once the instance is healthy again, the one of set-health stays"
    )
    replacement_of: Optional[uuid.UUID] = Field(
        default=None, description="The VM this instance replaces, until it is in service"
    )
    rebalance_recommended_at: Optional[datetime] = Field(
        default=None, description="Since when the instance is scheduled to be replaced (instance refresh, "
                                  "maximum instance lifetime)"
    )
    vnic_profile_ids: Optional[dict[str, uuid.UUID]] = Field(
        default=None, description="NIC name -> the vNIC profile of the group it was launched with (null: the group "
                                  "named no NICs); a profile no longer current means a former network"
    )
    affinity_group_ids: Optional[list[uuid.UUID]] = Field(
        default=None, description="The affinity groups the affinity setting of the group put the VM in (not those "
                                  "of its launch template)"
    )
    placement_reason: Optional[str] = Field(
        default=None, description="Why no host is suitable for the VM, like a hard affinity rule, or hosts that "
                                  "are full or not up: the instance stays Pending and starts once one is"
    )
    created_at: datetime
    updated_at: datetime


class ClusterConfigurationProfileBase(BaseModel):
    cpu_max: int
    ram_max: int


class ClusterConfigurationProfileCreate(ClusterConfigurationProfileBase):
    cpu_max: int = Field(gt=0, description="vCPUs")
    ram_max: int = Field(gt=0, description="GiB")


class ClusterConfigurationProfileUpdate(BaseModel):
    cpu_max: Optional[int] = Field(default=None, gt=0)
    ram_max: Optional[int] = Field(default=None, gt=0)


class ClusterConfigurationProfileResponse(ClusterConfigurationProfileBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    created_at: datetime
    updated_at: datetime


class AutoScalingTimerBase(BaseModel):
    not_before_up: Optional[datetime] = None
    not_before_down: Optional[datetime] = None


class AutoScalingTimerCreate(AutoScalingTimerBase):
    group_id: uuid.UUID


class AutoScalingTimerUpdate(BaseModel):
    not_before_up: Optional[datetime] = None
    not_before_down: Optional[datetime] = None


class AutoScalingTimerResponse(AutoScalingTimerBase):
    model_config = ConfigDict(from_attributes=True)

    group_id: uuid.UUID
    updated_at: datetime
