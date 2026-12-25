import uuid
from sqlalchemy import JSON, Column, String, Integer, ForeignKey, DECIMAL, TIMESTAMP, func, Boolean
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import relationship
from ovirt_autoscaling.db.database import Base


class ScalingRule(Base):
    __tablename__ = "scaling_rule"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    metric_name = Column(String, nullable=False)
    comparison_operator = Column(String, nullable=False)
    adjustment_type = Column(String, nullable=False)
    adjustment_value = Column(Integer, nullable=False)
    evaluation_period = Column(Integer, nullable=False)
    threshold = Column(DECIMAL, nullable=False)
    scaling_rule_type = Column(String, nullable=False)
    created_at = Column(TIMESTAMP, nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP, nullable=False, server_default=func.now(), onupdate=func.now())

    autoscaling_group_id = Column(
        PG_UUID(as_uuid=True),
        ForeignKey("autoscaling_group.id"),
        nullable=False
    )
    autoscaling_group = relationship("AutoScalingGroup", back_populates="scaling_rules")


class ClusterConfigurationProfile(Base):
    __tablename__ = "cluster_configuration_profile"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    cpu_max = Column(Integer, nullable=False)
    ram_max = Column(Integer, nullable=False)
    created_at = Column(TIMESTAMP, nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP, nullable=False, server_default=func.now(), onupdate=func.now())


class AutoScalingGroup(Base):
    __tablename__ = "autoscaling_group"

    id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name = Column(String, nullable=False)
    template_id = Column(PG_UUID(as_uuid=True), nullable=False)
    marked_for_deletion = Column(Boolean, nullable=False, default=False)
    # Free-form key/value labels of the group (passed on to hooks and VM metadata)
    tags = Column(JSON, nullable=False, default=dict)
    soft_scale_down_enabled = Column(Boolean, nullable=False, default=True)
    kubernetes_node = Column(Boolean, nullable=False, default=False)
    vm_cpu = Column(Integer, nullable=True)
    vm_ram = Column(Integer, nullable=True)

    cluster_configuration_profile_id = Column(
        PG_UUID(as_uuid=True),
        ForeignKey("cluster_configuration_profile.id"),
        nullable=False
    )

    min_size = Column(Integer, nullable=False)
    max_size = Column(Integer, nullable=False)
    desired_capacity = Column(Integer, nullable=False)
    naming_template = Column(String, nullable=False)
    created_at = Column(TIMESTAMP, nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP, nullable=False, server_default=func.now(), onupdate=func.now())

    scaling_rules = relationship(
        "ScalingRule",
        back_populates="autoscaling_group",
        cascade="all, delete-orphan",
        passive_deletes=True
    )

    cluster_configuration_profile = relationship("ClusterConfigurationProfile")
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

    id = Column(PG_UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    instance_id = Column(PG_UUID(as_uuid=True), nullable=False)
    status = Column(String, nullable=False)
    provisioned = Column(Boolean, nullable=False, default=False)
    provisioned_at = Column(TIMESTAMP(timezone=True), nullable=True)
    # Removal requested via API: 'drain' (once idle) or 'immediate'; such a removal is never cancelled
    termination_requested = Column(String, nullable=True)
    autoscaling_group_id = Column(
        PG_UUID(as_uuid=True),
        ForeignKey("autoscaling_group.id", ondelete="CASCADE"),
        nullable=True
    )
    created_at = Column(TIMESTAMP, nullable=False, server_default=func.now())
    updated_at = Column(TIMESTAMP, nullable=False, server_default=func.now(), onupdate=func.now())
    autoscaling_group = relationship("AutoScalingGroup", back_populates="instances")


class AutoScalingTimer(Base):
    __tablename__ = "autoscaling_timer"

    group_id = Column(
        PG_UUID(as_uuid=True),
        ForeignKey("autoscaling_group.id", ondelete="CASCADE"),
        primary_key=True,
        nullable=False
    )
    not_before_up = Column(TIMESTAMP(timezone=True), nullable=True)
    not_before_down = Column(TIMESTAMP(timezone=True), nullable=True)
    updated_at = Column(
        TIMESTAMP(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now()
    )

    autoscaling_group = relationship(
        "AutoScalingGroup",
        back_populates="timer"
    )
