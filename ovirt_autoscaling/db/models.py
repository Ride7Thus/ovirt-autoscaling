import uuid

from sqlalchemy import JSON, Boolean, Column, ForeignKey, Index, Integer, Text, UniqueConstraint
from sqlalchemy import false as sa_false
from sqlalchemy import true as sa_true
from sqlalchemy.orm import relationship

from ovirt_autoscaling.db.database import Base
from ovirt_autoscaling.db.types import Str, Threshold, Timestamp, UtcDateTime, Uuid, db_now


def created_at():
    return Column(Timestamp(), nullable=False, server_default=db_now())


def updated_at():
    return Column(Timestamp(), nullable=False, server_default=db_now(), onupdate=db_now())


class ScalingRule(Base):
    __tablename__ = "scaling_rule"

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    metric_name = Column(Str(), nullable=False)
    comparison_operator = Column(Str(), nullable=False)
    adjustment_type = Column(Str(), nullable=False)
    adjustment_value = Column(Integer, nullable=False)
    evaluation_period = Column(Integer, nullable=False)
    threshold = Column(Threshold(), nullable=False)
    scaling_rule_type = Column(Str(), nullable=False)
    created_at = created_at()
    updated_at = updated_at()

    autoscaling_group_id = Column(
        Uuid,
        ForeignKey("autoscaling_group.id"),
        nullable=False
    )
    autoscaling_group = relationship("AutoScalingGroup", back_populates="scaling_rules")


class ClusterConfigurationProfile(Base):
    __tablename__ = "cluster_configuration_profile"

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    cpu_max = Column(Integer, nullable=False)
    ram_max = Column(Integer, nullable=False)
    created_at = created_at()
    updated_at = updated_at()


class LaunchTemplate(Base):
    """Like an EC2 launch template: named, with immutable numbered versions"""
    __tablename__ = "launch_template"
    __table_args__ = (UniqueConstraint("name", name="uq_launch_template_name"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    name = Column(Str(), nullable=False)
    description = Column(Str(), nullable=True)
    default_version = Column(Integer, nullable=False)
    latest_version = Column(Integer, nullable=False)
    created_at = created_at()
    updated_at = updated_at()

    versions = relationship(
        "LaunchTemplateVersion",
        back_populates="launch_template",
        cascade="all, delete-orphan",
        passive_deletes=True
    )


class LaunchTemplateVersion(Base):
    """A version is never changed: a change is a new version"""
    __tablename__ = "launch_template_version"
    __table_args__ = (
        UniqueConstraint("launch_template_id", "version_number", name="uq_launch_template_version"),
    )

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    launch_template_id = Column(
        Uuid,
        ForeignKey("launch_template.id", ondelete="CASCADE"),
        nullable=False
    )
    version_number = Column(Integer, nullable=False)
    description = Column(Str(), nullable=True)
    template_id = Column(Uuid, nullable=False)
    cluster_id = Column(Uuid, nullable=True)
    cpu = Column(Integer, nullable=True)
    memory_gb = Column(Integer, nullable=True)
    instance_type_id = Column(Uuid, nullable=True)
    cpu_profile_id = Column(Uuid, nullable=True)
    disk_size_gb = Column(Integer, nullable=True)
    vnic_profiles = Column(JSON, nullable=False, default=list)
    placement = Column(JSON, nullable=True)
    custom_properties = Column(JSON, nullable=False, default=list)
    initialization = Column(JSON, nullable=True)
    # cloud_init / ignition / sysprep, from the OS type of the template when the version was made
    init_kind = Column(Str(), nullable=True)
    tags = Column(JSON, nullable=False, default=dict)
    # The metadata of the instances installs the lifecycle helper in cloud-init guests
    lifecycle_helper = Column(Boolean, nullable=False, default=True, server_default=sa_true())
    created_at = created_at()

    launch_template = relationship("LaunchTemplate", back_populates="versions")


class AutoScalingGroup(Base):
    __tablename__ = "autoscaling_group"
    __table_args__ = (UniqueConstraint("name", name="uq_autoscaling_group_name"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    name = Column(Str(), nullable=False)
    launch_template_id = Column(
        Uuid,
        ForeignKey("launch_template.id", name="fk_autoscaling_group_launch_template"),
        nullable=False
    )
    # A version number, '$Default' or '$Latest'
    launch_template_version = Column(Str(), nullable=False, default="$Default", server_default="$Default")
    marked_for_deletion = Column(Boolean, nullable=False, default=False)
    # 'metrics': the scaling rules change desired_capacity; 'manual': only the API does
    scaling_mode = Column(Str(), nullable=False, default="metrics", server_default="metrics")
    # Free-form key/value labels of the group (passed on to hooks and VM metadata)
    tags = Column(JSON, nullable=False, default=dict)
    soft_scale_down_enabled = Column(Boolean, nullable=False, default=True)

    cluster_configuration_profile_id = Column(
        Uuid,
        ForeignKey("cluster_configuration_profile.id"),
        nullable=False
    )

    min_size = Column(Integer, nullable=False)
    max_size = Column(Integer, nullable=False)
    desired_capacity = Column(Integer, nullable=False)
    naming_template = Column(Str(), nullable=False)
    # Seconds between the termination warning and the start of the termination (0: no warning)
    termination_notice_seconds = Column(Integer, nullable=False, default=120, server_default="120")
    new_instances_protected_from_scale_in = Column(Boolean, nullable=False, default=False, server_default=sa_false())
    # 'ovirt': the VM status; 'lb': also the members of the load balancer pools
    health_check_type = Column(Str(), nullable=False, default="ovirt", server_default="ovirt")
    # Seconds after an instance went in service before its health is checked
    health_check_grace_period = Column(Integer, nullable=False, default=300, server_default="300")
    # Instance maintenance policy (both set or both null): how many instances must stay healthy
    # and in service, and how many may run, while instances are replaced (% of desired_capacity)
    min_healthy_percentage = Column(Integer, nullable=True)
    max_healthy_percentage = Column(Integer, nullable=True)
    # Seconds an instance may serve before it is replaced (null: no limit)
    max_instance_lifetime = Column(Integer, nullable=True)
    # [{nic, network_id, security_group_ids}]: the NICs of new VMs get vNIC profiles of the
    # group on these networks instead of the profiles of the launch template (networks.py);
    # null as [] (a JSON column has no server default on MariaDB)
    network_interfaces = Column(JSON, nullable=True, default=list)
    # {rule, enforcing}: an affinity group the service makes, or {affinity_group_ids}: existing
    # ones (affinity.py); null: none
    affinity = Column(JSON(none_as_null=True), nullable=True)
    # [{process, reason, suspended_at}]: what the controller does not do for the group
    # (lifecycle.PROCESSES); null as []
    suspended_processes = Column(JSON(none_as_null=True), nullable=True)
    created_at = created_at()
    updated_at = updated_at()

    @property
    def instance_maintenance_policy(self) -> dict | None:
        """Both percentages, or None: the API shows and takes them as one object"""
        if self.min_healthy_percentage is None or self.max_healthy_percentage is None:
            return None
        return {"min_healthy_percentage": self.min_healthy_percentage,
                "max_healthy_percentage": self.max_healthy_percentage}

    @instance_maintenance_policy.setter
    def instance_maintenance_policy(self, policy: dict | None):
        policy = policy or {}
        self.min_healthy_percentage = policy.get("min_healthy_percentage")
        self.max_healthy_percentage = policy.get("max_healthy_percentage")

    scaling_rules = relationship(
        "ScalingRule",
        back_populates="autoscaling_group",
        cascade="all, delete-orphan",
        passive_deletes=True
    )

    cluster_configuration_profile = relationship("ClusterConfigurationProfile")
    launch_template = relationship("LaunchTemplate")
    instances = relationship(
        "Instance",
        back_populates="autoscaling_group",
        cascade="all, delete-orphan",
        passive_deletes=True
    )

    timer = relationship(
        "AutoScalingTimer",
        back_populates="autoscaling_group",
        uselist=False,
        cascade="all, delete-orphan",
        passive_deletes=True
    )


class Instance(Base):
    __tablename__ = "instance"

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    instance_id = Column(Uuid, nullable=False)
    status = Column(Str(), nullable=False)
    provisioned = Column(Boolean, nullable=False, default=False)
    provisioned_at = Column(UtcDateTime(), nullable=True)
    # Removal requested via API: 'drain' (once drained) or 'immediate'; such a removal is never cancelled
    termination_requested = Column(Str(), nullable=True)
    autoscaling_group_id = Column(
        Uuid,
        ForeignKey("autoscaling_group.id", ondelete="CASCADE"),
        nullable=True
    )
    # The launch template version the VM was created with (no foreign key: a version used by
    # instances cannot be deleted, see crud.delete_launch_template_version)
    launch_template_id = Column(Uuid, nullable=True)
    launch_template_version = Column(Integer, nullable=True)
    # AWS lifecycle state (lifecycle.py); status keeps 'failed' / 'terminating' for the controller
    lifecycle_state = Column(Str(), nullable=False, default="Pending", server_default="Pending")
    # When the termination starts (InService:TerminationNotice)
    termination_time = Column(UtcDateTime(), nullable=True)
    protected_from_scale_in = Column(Boolean, nullable=False, default=False, server_default=sa_false())
    # Lets the VM read its own metadata ({{ instance_token }}); never shown by the API
    instance_token = Column(Str(), nullable=True)
    # Healthy / Unhealthy (an unhealthy instance in service is replaced), and why
    health_status = Column(Str(), nullable=False, default="Healthy", server_default="Healthy")
    health_status_reason = Column(Text, nullable=True)
    # Who marked it unhealthy: 'health_check' or 'api'; null while healthy and for marks of before 2.3
    health_status_source = Column(Str(), nullable=True)
    # The oVirt id of the unhealthy instance this one replaces (launched before it is
    # terminated); cleared once this one is in service. Such an instance does not count
    # towards the desired capacity until then.
    replacement_of = Column(Uuid, nullable=True)
    # Since when the instance is scheduled to be replaced (an instance refresh, its maximum
    # lifetime): the rebalance recommendation of its metadata
    rebalance_recommended_at = Column(UtcDateTime(), nullable=True)
    # {nic: vNIC profile id}: the profiles of the group the VM was launched with (networks.py);
    # null: the group named no NICs then
    vnic_profile_ids = Column(JSON, nullable=True)
    # [disk id]: the disks the VM was created with, the ones deleted with it (ovirt.OwnDisks);
    # null: created before 2.1.1
    disk_ids = Column(JSON, nullable=True)
    # [affinity group id]: those the setting of the group put the VM in (affinity.py), not the
    # ones of its launch template version
    affinity_group_ids = Column(JSON(none_as_null=True), nullable=True)
    # Why no host is suitable for the VM: it waits for one and is not replaced meanwhile
    placement_reason = Column(Text, nullable=True)
    # When placement_reason last changed (the DB clock): a launch is stuck only so long after it
    placement_changed_at = Column(Timestamp(), nullable=True)
    created_at = created_at()
    updated_at = updated_at()
    autoscaling_group = relationship("AutoScalingGroup", back_populates="instances")


class GroupAffinityGroup(Base):
    """
    An affinity group the service made for an autoscaling group in a cluster (affinity.py). No
    foreign key: the row outlives its group until the affinity group is removed in the engine.
    """
    __tablename__ = "group_affinity_group"

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, nullable=False, index=True)
    cluster_id = Column(Uuid, nullable=False)
    # null until it is made in the engine
    affinity_group_id = Column(Uuid, nullable=True)
    # asg-<group> (follows a rename of the group)
    name = Column(Str(), nullable=True)
    # False: of a former cluster or setting; removed once no instance is in it
    current = Column(Boolean, nullable=False, default=True, server_default=sa_true())
    created_at = created_at()
    updated_at = updated_at()


class GroupVnicProfile(Base):
    """
    A vNIC profile the service made for a NIC of a group (networks.py). No foreign key: the
    profile outlives its group (or a change of its network) while VMs still use it, and the
    row is removed once the profile is.
    """
    __tablename__ = "group_vnic_profile"

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, nullable=False, index=True)
    nic = Column(Str(), nullable=False)
    network_id = Column(Uuid, nullable=False)
    # null until the profile is made in the engine
    vnic_profile_id = Column(Uuid, nullable=True)
    # asg-<group>-<nic> (follows a rename of the group while current)
    name = Column(Str(), nullable=True)
    # The security groups of the profile (null: the default of the provider)
    security_group_ids = Column(JSON, nullable=True)
    # The security groups the ports of the VMs on the profile were last given
    ports_security_group_ids = Column(JSON, nullable=True)
    # False: the group no longer launches with it; removed once no VM uses it
    current = Column(Boolean, nullable=False, default=True, server_default=sa_true())
    created_at = created_at()
    updated_at = updated_at()


class InstanceRefresh(Base):
    """
    Like an AWS instance refresh: the instances of a group are replaced, in batches bounded by
    the minimum and maximum healthy percentage, by instances of the launch template version the
    group launches (the desired configuration, when given, is set on the group at the start).
    """
    __tablename__ = "instance_refresh"
    __table_args__ = (Index("ix_instance_refresh_group", "autoscaling_group_id"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    status = Column(Str(), nullable=False)
    status_reason = Column(Text, nullable=True)
    # The desired configuration as requested (null: the configuration of the group)
    desired_launch_template_id = Column(Uuid, nullable=True)
    desired_launch_template_version = Column(Str(), nullable=True)
    # The configuration of the group before it, restored by a rollback
    previous_launch_template_id = Column(Uuid, nullable=True)
    previous_launch_template_version = Column(Str(), nullable=True)
    # The version the instances are replaced with, resolved when the refresh (or its rollback) starts
    target_launch_template_id = Column(Uuid, nullable=True)
    target_launch_template_version = Column(Integer, nullable=True)
    # Preferences
    min_healthy_percentage = Column(Integer, nullable=False)
    max_healthy_percentage = Column(Integer, nullable=False)
    instance_warmup = Column(Integer, nullable=False)
    skip_matching = Column(Boolean, nullable=False, default=False)
    checkpoint_percentages = Column(JSON, nullable=True)
    checkpoint_delay = Column(Integer, nullable=False, default=3600)
    auto_rollback = Column(Boolean, nullable=False, default=False)
    scale_in_protected_instances = Column(Str(), nullable=False, default="Ignore")
    # The VMs to replace, chosen when the refresh (or its rollback) starts (null: not chosen yet)
    instance_ids = Column(JSON, nullable=True)
    instances_to_update = Column(Integer, nullable=False, default=0)
    percentage_complete = Column(Integer, nullable=False, default=0)
    last_checkpoint = Column(Integer, nullable=False, default=0)
    checkpoint_until = Column(UtcDateTime(), nullable=True)
    start_time = Column(UtcDateTime(), nullable=True)
    end_time = Column(UtcDateTime(), nullable=True)
    created_at = created_at()
    updated_at = updated_at()

    @property
    def desired_configuration(self) -> dict | None:
        if self.desired_launch_template_id is None:
            return None
        return {"launch_template_id": self.desired_launch_template_id,
                "launch_template_version": self.desired_launch_template_version}

    @property
    def rollback_configuration(self) -> dict | None:
        """What a rollback restores: the configuration of the group before the refresh"""
        if self.previous_launch_template_id is None:
            return None
        return {"launch_template_id": self.previous_launch_template_id,
                "launch_template_version": self.previous_launch_template_version}

    @property
    def preferences(self) -> dict:
        return {
            "min_healthy_percentage": self.min_healthy_percentage,
            "max_healthy_percentage": self.max_healthy_percentage,
            "instance_warmup": self.instance_warmup,
            "skip_matching": self.skip_matching,
            "checkpoint_percentages": self.checkpoint_percentages,
            "checkpoint_delay": self.checkpoint_delay,
            "auto_rollback": self.auto_rollback,
            "scale_in_protected_instances": self.scale_in_protected_instances,
        }


class LbAttachment(Base):
    """A load balancer pool the instances of a group are members of (like an attached target group)"""
    __tablename__ = "lb_attachment"
    __table_args__ = (
        UniqueConstraint("autoscaling_group_id", "pool_id", "protocol_port", name="uq_lb_attachment_pool_port"),
    )

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    pool_id = Column(Uuid, nullable=False)
    loadbalancer_id = Column(Uuid, nullable=True)
    # The port of the members, and their subnet (null: the VIP subnet of the load balancer)
    protocol_port = Column(Integer, nullable=False)
    subnet_id = Column(Uuid, nullable=True)
    # Seconds a member takes no new connections before the VM goes on (AWS deregistration delay)
    deregistration_delay = Column(Integer, nullable=False, default=300, server_default="300")
    # Added, or Removing: its members are deregistered, then the attachment is deleted
    state = Column(Str(), nullable=False, default="Added", server_default="Added")
    created_at = created_at()
    updated_at = updated_at()


class InstanceLbMember(Base):
    """The member of one instance in the pool of one attachment"""
    __tablename__ = "instance_lb_member"
    __table_args__ = (UniqueConstraint("attachment_id", "instance_id", name="uq_instance_lb_member"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    attachment_id = Column(Uuid, ForeignKey("lb_attachment.id", ondelete="CASCADE"), nullable=False)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    # the oVirt VM id, like Instance.instance_id (the row outlives the instance until the member is deleted)
    instance_id = Column(Uuid, nullable=False, index=True)
    pool_id = Column(Uuid, nullable=False)
    member_id = Column(Uuid, nullable=True)
    address = Column(Str(), nullable=False)
    protocol_port = Column(Integer, nullable=False)
    subnet_id = Column(Uuid, nullable=True)
    # InService (takes connections) or Draining (admin_state_up false until drain_until)
    state = Column(Str(), nullable=False, default="InService", server_default="InService")
    drain_until = Column(UtcDateTime(), nullable=True)
    # operating_status of the member at the last check (ONLINE, ERROR, NO_MONITOR, OFFLINE)
    operating_status = Column(Str(), nullable=True)
    created_at = created_at()
    updated_at = updated_at()


class NotificationTarget(Base):
    """Where messages go: a webhook, an SNS topic, an SQS queue or an AMQP exchange"""
    __tablename__ = "notification_target"
    __table_args__ = (UniqueConstraint("name", name="uq_notification_target_name"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    name = Column(Str(), nullable=False)
    type = Column(Str(), nullable=False)
    # webhook URL, SQS queue URL or AMQP URL (without the password)
    url = Column(Text, nullable=True)
    topic_arn = Column(Text, nullable=True)
    region = Column(Str(), nullable=True)
    endpoint_url = Column(Text, nullable=True)
    access_key_id = Column(Str(), nullable=True)
    exchange = Column(Str(), nullable=True)
    routing_key = Column(Str(), nullable=True)
    verify_tls = Column(Boolean, nullable=False, default=True, server_default=sa_true())
    ca_file = Column(Text, nullable=True)
    # HMAC key of a webhook, AWS secret access key or AMQP password: written, never read back
    secret = Column(Text, nullable=True)
    created_at = created_at()
    updated_at = updated_at()


class LifecycleHook(Base):
    """Like an AWS lifecycle hook: instances wait in Pending:Wait / Terminating:Wait for its action"""
    __tablename__ = "lifecycle_hook"
    __table_args__ = (UniqueConstraint("autoscaling_group_id", "name", name="uq_lifecycle_hook_name"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    name = Column(Str(), nullable=False)
    transition = Column(Str(), nullable=False)
    default_result = Column(Str(), nullable=False, default="ABANDON")
    heartbeat_timeout = Column(Integer, nullable=False, default=3600)
    notification_target_id = Column(
        Uuid, ForeignKey("notification_target.id", name="fk_lifecycle_hook_target"), nullable=True
    )
    notification_metadata = Column(Text, nullable=True)
    created_at = created_at()
    updated_at = updated_at()


class LifecycleAction(Base):
    """One hook of one instance's transition; the token is what may complete it"""
    __tablename__ = "lifecycle_action"
    __table_args__ = (UniqueConstraint("token", name="uq_lifecycle_action_token"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    token = Column(Str(), nullable=False)
    # A deleted hook completes its actions first; they stay until their transition ends
    lifecycle_hook_id = Column(Uuid, ForeignKey("lifecycle_hook.id", ondelete="SET NULL"), nullable=True)
    lifecycle_hook_name = Column(Str(), nullable=False)
    # the oVirt VM id, like Instance.instance_id
    instance_id = Column(Uuid, nullable=False, index=True)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    transition = Column(Str(), nullable=False)
    started_at = Column(UtcDateTime(), nullable=False)
    # the heartbeat timeout runs out at expires_at; no heartbeat moves it past global_timeout_at
    expires_at = Column(UtcDateTime(), nullable=False)
    global_timeout_at = Column(UtcDateTime(), nullable=False)
    # CONTINUE / ABANDON once completed; completed_by: api, timeout or the controller (cancelled)
    result = Column(Str(), nullable=True)
    completed_at = Column(UtcDateTime(), nullable=True)
    completed_by = Column(Str(), nullable=True)
    # the message reached the target (resent after a restart otherwise)
    notified_at = Column(UtcDateTime(), nullable=True)

    lifecycle_hook = relationship("LifecycleHook")


class GroupNotification(Base):
    """Like an AWS notification configuration: the events of a group a target gets"""
    __tablename__ = "group_notification"

    autoscaling_group_id = Column(
        Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), primary_key=True, nullable=False
    )
    notification_target_id = Column(
        Uuid, ForeignKey("notification_target.id", name="fk_group_notification_target"), primary_key=True,
        nullable=False
    )
    events = Column(JSON, nullable=False, default=list)
    created_at = created_at()
    updated_at = updated_at()


class ScalingActivity(Base):
    """What the group did to its instances (launch, termination, ...), like AWS scaling activities"""
    __tablename__ = "scaling_activity"
    __table_args__ = (Index("ix_scaling_activity_group_started", "autoscaling_group_id", "started_at"),)

    id = Column(Uuid, primary_key=True, default=uuid.uuid4)
    autoscaling_group_id = Column(Uuid, ForeignKey("autoscaling_group.id", ondelete="CASCADE"), nullable=False)
    instance_id = Column(Uuid, nullable=True)
    activity = Column(Str(), nullable=False)
    description = Column(Text, nullable=False)
    cause = Column(Text, nullable=True)
    status = Column(Str(), nullable=False)
    status_message = Column(Text, nullable=True)
    started_at = Column(UtcDateTime(), nullable=False)
    ended_at = Column(UtcDateTime(), nullable=True)


class AutoScalingTimer(Base):
    __tablename__ = "autoscaling_timer"

    group_id = Column(
        Uuid,
        ForeignKey("autoscaling_group.id", ondelete="CASCADE"),
        primary_key=True,
        nullable=False
    )
    not_before_up = Column(UtcDateTime(), nullable=True)
    not_before_down = Column(UtcDateTime(), nullable=True)
    updated_at = Column(
        UtcDateTime(),
        nullable=False,
        server_default=db_now(),
        onupdate=db_now()
    )

    autoscaling_group = relationship(
        "AutoScalingGroup",
        back_populates="timer"
    )


class ControllerLease(Base):
    """
    Leader election: the controller whose lease has not expired is the only active one.
    expires_at is on the DB clock, so the clocks of the hosts do not matter.
    """
    __tablename__ = "controller_lease"

    name = Column(Str(), primary_key=True)
    holder = Column(Str(), nullable=True)
    expires_at = Column(Timestamp(), nullable=False)
