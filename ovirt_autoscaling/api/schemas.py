"""
The models of the API v2. Their class names are the schema names of the OpenAPI contract
(docs/openapi/autoscaling-v2.yaml) the GUI is built against.
"""
import uuid
from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from ovirt_autoscaling.db.schemas import (
    AutoScalingGroupCreate,
    AutoScalingGroupResponse,
    AutoScalingGroupUpdate,
    ClusterConfigurationProfileCreate,
    ClusterConfigurationProfileResponse,
    ClusterConfigurationProfileUpdate,
    ComparisonOperator,
    Description,
    InstanceResponse,
    LaunchName,
    LaunchTemplateData,
    LaunchTemplateResponse,
    LaunchTemplateVersionResponse,
    MetricName,
    SetDesiredCapacity,
)


class Group(AutoScalingGroupResponse):
    pass


class GroupCreate(AutoScalingGroupCreate):
    pass


class GroupUpdate(AutoScalingGroupUpdate):
    """Only the fields given change"""


class LaunchTemplate(LaunchTemplateResponse):
    """default_version is what groups with '$Default' launch, latest_version what '$Latest' ones do"""


class LaunchTemplateCreate(BaseModel):
    name: LaunchName
    description: Optional[Description] = None
    version: LaunchTemplateData = Field(description="The data of version 1")


class LaunchTemplateUpdate(BaseModel):
    name: Optional[LaunchName] = None
    description: Optional[Description] = None
    default_version: Optional[int] = Field(default=None, gt=0)


class LaunchTemplateVersion(LaunchTemplateVersionResponse):
    warnings: list[str] = Field(
        default_factory=list, description="Only in the answer to its creation: what may not work as expected"
    )


class LaunchTemplateVersionCreate(LaunchTemplateData):
    """
    A new version, which becomes the latest: the data of source_version with the fields given
    here laid over it, or, without source_version, these fields alone
    """
    source_version: Optional[int] = Field(default=None, gt=0)
    template_id: Optional[uuid.UUID] = Field(default=None, description="Required without source_version")


class DesiredCapacity(SetDesiredCapacity):
    pass


class PolicyCreate(BaseModel):
    """A scaling rule of a group ('metrics' scaling mode)"""
    metric_name: MetricName
    comparison_operator: ComparisonOperator = Field(description="'>' / '>=' scale up, '<' / '<=' scale down")
    threshold: float = Field(gt=0, le=100, description="Percent")
    evaluation_period: int = Field(gt=0, description="Minutes")
    adjustment_value: int = Field(gt=0, description="Instances to add or remove")


class PolicyUpdate(BaseModel):
    metric_name: Optional[MetricName] = None
    comparison_operator: Optional[ComparisonOperator] = None
    threshold: Optional[float] = Field(default=None, gt=0, le=100)
    evaluation_period: Optional[int] = Field(default=None, gt=0)
    adjustment_value: Optional[int] = Field(default=None, gt=0)


class Policy(PolicyCreate):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    created_at: datetime
    updated_at: datetime


class ClusterProfile(ClusterConfigurationProfileResponse):
    pass


class ClusterProfileCreate(ClusterConfigurationProfileCreate):
    pass


class ClusterProfileUpdate(ClusterConfigurationProfileUpdate):
    pass


class Instance(InstanceResponse):
    """instance_id is the oVirt VM id; id is the row id (its last 6 characters end the VM name)"""


class TokenRequest(BaseModel):
    username: str = Field(min_length=1, description="<login>@<profile>, e.g. admin@internal")
    password: str


class Token(BaseModel):
    token: str = Field(description="Send it as 'Authorization: Bearer <token>' or 'X-Auth-Token: <token>'")
    expires_at: Optional[datetime] = None


class ControllerInfo(BaseModel):
    healthy: bool
    leader: bool


class Info(BaseModel):
    version: str
    metrics_source: Literal["prometheus", "dwh"]
    min_evaluation_period: int = Field(description="Minutes a cpu / ram policy has to cover at least")
    auth_plugin: str
    controller: ControllerInfo


class ErrorDetail(BaseModel):
    """One problem of a request outside the schema"""
    loc: list[str | int]
    msg: str
    type: str


class Error(BaseModel):
    """The body of every error answer"""
    detail: str | list[ErrorDetail] = Field(
        description="The message; for a request outside the schema (422) the list of its problems"
    )
