import uuid
from datetime import datetime
from typing import Annotated, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

# cpu / ram come from the metrics source (Prometheus or DWH), *_requests from Kubernetes
MetricName = Literal["cpu", "ram", "cpu_requests", "ram_requests"]
# '>' / '>=' rules scale up, '<' / '<=' rules scale down
ComparisonOperator = Literal[">", ">=", "<", "<="]
# Removal requested via API: delete once idle / right away
TerminationMode = Literal["drain", "immediate"]
# metrics: the scaling rules change desired_capacity; manual: only the API does
ScalingMode = Literal["manual", "metrics"]


NULLABLE_GROUP_FIELDS = {"vm_cpu", "vm_ram"}

TagKey = Annotated[str, Field(min_length=1, max_length=128)]
TagValue = Annotated[str, Field(max_length=256)]
Tags = dict[TagKey, TagValue]


def check_min_max(min_size: Optional[int], max_size: Optional[int]) -> None:
    if min_size is not None and max_size is not None and min_size > max_size:
        raise ValueError(f"min_size ({min_size}) must not exceed max_size ({max_size})")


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


class AutoScalingGroupBase(BaseModel):
    name: str
    template_id: uuid.UUID
    cluster_configuration_profile_id: uuid.UUID
    min_size: int
    max_size: int
    desired_capacity: int
    naming_template: str
    scaling_mode: ScalingMode = "metrics"
    tags: Tags = Field(default_factory=dict)
    soft_scale_down_enabled: bool = True
    kubernetes_node: bool = False
    vm_cpu: Optional[int] = None
    vm_ram: Optional[int] = None


class AutoScalingGroupCreate(AutoScalingGroupBase):
    name: str = Field(min_length=1)
    naming_template: str = Field(min_length=1)
    min_size: int = Field(ge=0)
    max_size: int = Field(ge=0)
    vm_cpu: Optional[int] = Field(default=None, gt=0, description="vCPUs of new VMs instead of the template's")
    vm_ram: Optional[int] = Field(default=None, gt=0, description="GiB of RAM of new VMs instead of the template's")
    # Clamped into [min_size, max_size] by the controller
    desired_capacity: int = Field(ge=0)

    @model_validator(mode="after")
    def _check_sizes(self):
        check_min_max(self.min_size, self.max_size)
        return self


class AutoScalingGroupUpdate(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1)
    template_id: Optional[uuid.UUID] = None
    cluster_configuration_profile_id: Optional[uuid.UUID] = None
    min_size: Optional[int] = Field(default=None, ge=0)
    max_size: Optional[int] = Field(default=None, ge=0)
    desired_capacity: Optional[int] = Field(default=None, ge=0)
    naming_template: Optional[str] = Field(default=None, min_length=1)
    scaling_mode: Optional[ScalingMode] = None
    tags: Optional[Tags] = None
    soft_scale_down_enabled: Optional[bool] = None
    kubernetes_node: Optional[bool] = None
    vm_cpu: Optional[int] = Field(default=None, gt=0)
    vm_ram: Optional[int] = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _check_sizes(self):
        check_min_max(self.min_size, self.max_size)
        return self


class AutoScalingGroupResponse(AutoScalingGroupBase):
    model_config = ConfigDict(from_attributes=True)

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


class InstanceCreate(InstanceBase):
    pass


class InstanceUpdate(BaseModel):
    instance_id: Optional[uuid.UUID] = None
    status: Optional[str] = None
    provisioned: Optional[bool] = None
    provisioned_at: Optional[datetime] = None
    autoscaling_group_id: Optional[uuid.UUID] = None


class InstanceResponse(InstanceBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    provisioned_at: Optional[datetime] = None
    termination_requested: Optional[TerminationMode] = None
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
