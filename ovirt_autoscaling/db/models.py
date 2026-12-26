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
    created_at = created_at()

    launch_template = relationship("LaunchTemplate", back_populates="versions")


class AutoScalingGroup(Base):
    __tablename__ = "autoscaling_group"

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
    kubernetes_node = Column(Boolean, nullable=False, default=False)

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
    created_at = created_at()
    updated_at = updated_at()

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
    created_at = created_at()
    updated_at = updated_at()
    autoscaling_group = relationship("AutoScalingGroup", back_populates="instances")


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
