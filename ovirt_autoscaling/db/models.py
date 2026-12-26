import uuid

from sqlalchemy import JSON, Boolean, Column, ForeignKey, Integer, UniqueConstraint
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
    created_at = created_at()
    updated_at = updated_at()
    autoscaling_group = relationship("AutoScalingGroup", back_populates="instances")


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
