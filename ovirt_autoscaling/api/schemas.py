"""
The models of the API v2. Their class names are the schema names of the OpenAPI contract
(docs/openapi/autoscaling-v2.yaml) the GUI is built against.
"""
import uuid
from datetime import datetime
from typing import Annotated, Literal, Optional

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
    InstanceRefreshResponse,
    InstanceResponse,
    LaunchName,
    LaunchTemplateData,
    LaunchTemplateResponse,
    LaunchTemplateVersionResponse,
    MetricName,
    SetDesiredCapacity,
)
from ovirt_autoscaling.db.schemas import InstanceRefreshCreate as InstanceRefreshCreateBase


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


class InstanceProtection(BaseModel):
    """Like AWS SetInstanceProtection"""
    protected_from_scale_in: bool


class DetachInstance(BaseModel):
    """Like AWS DetachInstances"""
    decrement_desired_capacity: bool = Field(
        default=False, description="Lower desired_capacity by one (409 at min_size); otherwise the group "
                                   "launches a replacement"
    )


class InstanceHealth(BaseModel):
    """Like AWS SetInstanceHealth"""
    health_status: Literal["Healthy", "Unhealthy"] = Field(
        description="Unhealthy: the instance is replaced like one that failed its health check; Healthy takes "
                    "that back until the replacement has started (409 after)"
    )
    should_respect_grace_period: bool = Field(
        default=True, description="Refuse (409) Unhealthy during the health check grace period of the group"
    )


class EnterStandby(BaseModel):
    """Like AWS EnterStandby"""
    decrement_desired_capacity: bool = Field(
        default=False, description="Lower desired_capacity by one (409 at min_size); otherwise the group "
                                   "launches a replacement"
    )


# ---- Instance refresh ----

class InstanceRefreshCreate(InstanceRefreshCreateBase):
    pass


class InstanceRefresh(InstanceRefreshResponse):
    """
    Like an AWS instance refresh. Active: Pending, InProgress, Cancelling, RollbackInProgress;
    ended: Successful, Failed, Cancelled, RollbackSuccessful, RollbackFailed.
    """


# ---- Load balancers ----

class LoadBalancerAttachmentCreate(BaseModel):
    """
    A pool of a load balancer of ovirt-provider-ovn (Octavia API): every instance in service
    of the group is a member of it, at its address in subnet_id and protocol_port
    """
    pool_id: uuid.UUID
    protocol_port: int = Field(ge=1, le=65535, description="The port of the members")
    subnet_id: Optional[uuid.UUID] = Field(
        default=None, description="The subnet of the member addresses; missing: the VIP subnet of the load balancer"
    )
    deregistration_delay: int = Field(
        default=300, ge=0, le=3600,
        description="Seconds a leaving member takes no new connections (open ones go on) before the VM goes on"
    )


class LoadBalancerAttachmentUpdate(BaseModel):
    deregistration_delay: int = Field(ge=0, le=3600)


class LoadBalancerAttachment(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    pool_id: uuid.UUID
    loadbalancer_id: Optional[uuid.UUID] = None
    protocol_port: int
    subnet_id: Optional[uuid.UUID] = None
    deregistration_delay: int
    state: Literal["Added", "Removing"] = Field(
        description="Removing: the members drain and are deleted, then the attachment is"
    )
    members: dict[str, int] = Field(default_factory=dict, description="Members by state (InService, Draining)")
    warnings: list[str] = Field(
        default_factory=list, description="Only in the answer to its creation: what may not work as expected"
    )
    created_at: datetime
    updated_at: datetime


class LoadBalancerMember(BaseModel):
    """The member of one instance in the pool"""
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    attachment_id: uuid.UUID
    instance_id: uuid.UUID = Field(description="The oVirt VM id")
    pool_id: uuid.UUID
    member_id: Optional[uuid.UUID] = Field(default=None, description="The member id at the provider")
    address: str
    protocol_port: int
    subnet_id: Optional[uuid.UUID] = None
    state: Literal["InService", "Draining"] = Field(
        description="Draining: takes no new connections (admin_state_up false) until drain_until"
    )
    drain_until: Optional[datetime] = None
    operating_status: Optional[str] = Field(
        default=None, description="Of the health monitor at the last check: ONLINE, ERROR, NO_MONITOR, OFFLINE"
    )
    created_at: datetime
    updated_at: datetime


# ---- Lifecycle hooks ----

HookName = Annotated[str, Field(min_length=1, max_length=255, pattern=r"^[A-Za-z0-9\-_/.]+$")]
Transition = Literal["autoscaling:EC2_INSTANCE_LAUNCHING", "autoscaling:EC2_INSTANCE_TERMINATING"]
LifecycleResult = Literal["CONTINUE", "ABANDON"]


class LifecycleHookCreate(BaseModel):
    """
    Like an AWS lifecycle hook. Instances wait in Pending:Wait (launching: after the VM got its
    address, before it is in service) or Terminating:Wait (terminating: after the termination
    notice, before a Kubernetes node is drained and the VM deleted) until the action is
    completed, or its heartbeat timeout runs out (then default_result applies). ABANDON of a
    launching action deletes the VM; the group launches another one.
    """
    name: HookName
    transition: Transition
    default_result: LifecycleResult = "ABANDON"
    heartbeat_timeout: int = Field(default=3600, ge=30, le=7200, description="Seconds")
    notification_target_id: Optional[uuid.UUID] = Field(
        default=None, description="Where the message of an action goes; without one the action is completed "
                                  "via the API only"
    )
    notification_metadata: Optional[str] = Field(default=None, max_length=1023,
                                                 description="Passed on in the message")


class LifecycleHookUpdate(BaseModel):
    name: Optional[HookName] = None
    default_result: Optional[LifecycleResult] = None
    heartbeat_timeout: Optional[int] = Field(default=None, ge=30, le=7200)
    notification_target_id: Optional[uuid.UUID] = None
    notification_metadata: Optional[str] = Field(default=None, max_length=1023)


class LifecycleHook(LifecycleHookCreate):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    created_at: datetime
    updated_at: datetime


class LifecycleActionResult(BaseModel):
    result: LifecycleResult


class InstanceLifecycleActionResult(LifecycleActionResult):
    lifecycle_hook_name: Optional[HookName] = Field(
        default=None, description="Needed when the instance waits for several hooks"
    )


class LifecycleAction(BaseModel):
    """An action of a lifecycle hook for one instance (its token is only in the message)"""
    model_config = ConfigDict(from_attributes=True)

    lifecycle_hook_id: Optional[uuid.UUID] = Field(default=None, description="None once the hook was deleted")
    lifecycle_hook_name: str
    instance_id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    transition: Transition
    started_at: datetime
    expires_at: datetime = Field(description="The heartbeat timeout runs out")
    global_timeout_at: datetime = Field(description="No heartbeat moves expires_at past it")
    result: Optional[LifecycleResult] = None
    completed_at: Optional[datetime] = None
    completed_by: Optional[str] = Field(default=None, description="api, timeout, hook deleted, cancelled, ...")
    notified_at: Optional[datetime] = None


# ---- Notification targets ----

TargetType = Literal["webhook", "sns", "sqs", "amqp"]


class NotificationTargetBase(BaseModel):
    """
    Where messages go. webhook: url (HTTP POST of the JSON message, signed with the secret,
    see docs/lifecycle.md); sns: topic_arn and region; sqs: url (the queue URL) and region;
    amqp: url (amqp[s]://user@host[:port]/[vhost], the password is the secret), exchange
    ('' or missing: the default exchange) and routing_key. sns / sqs: access_key_id with the
    secret access key as secret, or none for the default credentials of botocore;
    endpoint_url for an SNS / SQS compatible service.
    """
    name: Annotated[str, Field(min_length=1, max_length=128)]
    type: TargetType
    url: Optional[str] = Field(default=None, max_length=2048)
    topic_arn: Optional[str] = Field(default=None, max_length=1024)
    region: Optional[str] = Field(default=None, max_length=64)
    endpoint_url: Optional[str] = Field(default=None, max_length=2048)
    access_key_id: Optional[str] = Field(default=None, max_length=128)
    exchange: Optional[str] = Field(default=None, max_length=255)
    routing_key: Optional[str] = Field(default=None, max_length=255)
    verify_tls: bool = True
    ca_file: Optional[str] = Field(default=None, max_length=1024, description="CA bundle on the service host")


class NotificationTargetCreate(NotificationTargetBase):
    secret: Optional[str] = Field(default=None, max_length=4096,
                                  description="Webhook HMAC key, AWS secret access key or AMQP password; "
                                              "stored encrypted, never read back")


class NotificationTargetUpdate(BaseModel):
    """The fields given change; secret: a new one, '' removes it, missing keeps it"""
    name: Optional[Annotated[str, Field(min_length=1, max_length=128)]] = None
    url: Optional[str] = Field(default=None, max_length=2048)
    topic_arn: Optional[str] = Field(default=None, max_length=1024)
    region: Optional[str] = Field(default=None, max_length=64)
    endpoint_url: Optional[str] = Field(default=None, max_length=2048)
    access_key_id: Optional[str] = Field(default=None, max_length=128)
    exchange: Optional[str] = Field(default=None, max_length=255)
    routing_key: Optional[str] = Field(default=None, max_length=255)
    verify_tls: Optional[bool] = None
    ca_file: Optional[str] = Field(default=None, max_length=1024)
    secret: Optional[str] = Field(default=None, max_length=4096)


class NotificationTarget(NotificationTargetBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    secret_set: bool = Field(description="A secret is stored")
    used_by: list[str] = Field(default_factory=list, description="Lifecycle hooks and groups that send to it")
    created_at: datetime
    updated_at: datetime


class NotificationTestResult(BaseModel):
    delivered: bool
    error: Optional[str] = None


# ---- Kubernetes clusters ----

KubernetesClusterStatus = Literal["Pending", "Ready", "Unreachable", "Unauthorized", "Forbidden", "Mismatch"]
_API_URL = Field(max_length=2048, description="https://host[:port] of the Kubernetes API, no path")
_CA_DATA = Field(default=None, max_length=262144,
                 description="base64 of the PEM CA certificates, as certificate-authority-data of a kubeconfig; "
                             "null: the CA of the system")
_TOKEN = Field(default=None, max_length=16384,
               description="ServiceAccount token; stored encrypted, never read back")


class KubernetesClusterBase(BaseModel):
    """
    A connection to the API of a Kubernetes cluster for the groups of its nodes. The token
    needs the rights in README (Kubernetes node groups). Pending (no token) and Mismatch
    (another cluster answers at the address) stop every request to the cluster.
    """
    name: Annotated[str, Field(min_length=1, max_length=128)]
    description: Optional[str] = Field(default=None, max_length=4096)
    api_url: str = _API_URL
    ca_data: Optional[str] = _CA_DATA


class KubernetesClusterCreate(KubernetesClusterBase):
    token: Optional[str] = _TOKEN


class KubernetesClusterUpdate(BaseModel):
    """The fields given change; token: a new one, '' removes it (Pending), missing keeps it"""
    name: Optional[Annotated[str, Field(min_length=1, max_length=128)]] = None
    description: Optional[str] = Field(default=None, max_length=4096)
    api_url: Optional[str] = Field(default=None, max_length=2048)
    ca_data: Optional[str] = _CA_DATA
    token: Optional[str] = _TOKEN


class KubernetesCluster(KubernetesClusterBase):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    token_set: bool = Field(description="A token is stored")
    token_expires_at: Optional[datetime] = Field(
        default=None, description="exp of the token (a JWT); null: no expiry or not a JWT")
    revision: int = Field(description="Grows when api_url, ca_data or the token change")
    cluster_uid: Optional[str] = Field(
        default=None, description="UID of the namespace kube-system, remembered at the first connection")
    status: KubernetesClusterStatus
    status_reason: Optional[str] = None
    kubernetes_version: Optional[str] = None
    checked_at: Optional[datetime] = None
    used_by: list[str] = Field(default_factory=list, description="Groups of its nodes")
    created_at: datetime
    updated_at: datetime


class KubernetesClusterTestResult(BaseModel):
    status: KubernetesClusterStatus
    status_reason: Optional[str] = None
    kubernetes_version: Optional[str] = None
    cluster_uid: Optional[str] = None
    missing_permissions: list[str] = Field(default_factory=list)


# ---- Group notifications ----

NotificationEvent = Literal[
    "autoscaling:EC2_INSTANCE_LAUNCH", "autoscaling:EC2_INSTANCE_LAUNCH_ERROR",
    "autoscaling:EC2_INSTANCE_TERMINATE", "autoscaling:EC2_INSTANCE_TERMINATE_ERROR",
    "autoscaling:EC2_INSTANCE_TERMINATION_WARNING", "autoscaling:EC2_INSTANCE_TERMINATION_WARNING_CANCELLED",
]


class GroupNotificationPut(BaseModel):
    """Like an AWS notification configuration: the events of the group the target gets"""
    events: list[NotificationEvent] = Field(min_length=1)


class GroupNotification(GroupNotificationPut):
    model_config = ConfigDict(from_attributes=True)

    autoscaling_group_id: uuid.UUID
    notification_target_id: uuid.UUID
    created_at: datetime
    updated_at: datetime


# ---- Scaling activities ----

class Activity(BaseModel):
    """What the group did, like an AWS scaling activity"""
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    autoscaling_group_id: uuid.UUID
    instance_id: Optional[uuid.UUID] = None
    activity: Literal["launch", "terminate", "detach", "enter_standby", "exit_standby"]
    description: str
    cause: Optional[str] = None
    status: Literal["InProgress", "Successful", "Failed", "Cancelled"]
    status_message: Optional[str] = None
    started_at: datetime
    ended_at: Optional[datetime] = None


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


# ---- Metadata of an instance (metadata.py): the keys of the AWS instance metadata paths ----

class _Tree(BaseModel):
    model_config = ConfigDict(populate_by_name=True)


class MetadataAutoscaling(_Tree):
    group_name: str = Field(alias="group-name")
    target_lifecycle_state: Literal["InService", "Standby", "Terminated", "Detached"] = Field(
        alias="target-lifecycle-state", description="Like meta-data/autoscaling/target-lifecycle-state")


class MetadataInstanceAction(_Tree):
    action: Literal["terminate"]
    time: str


class MetadataSpot(_Tree):
    """Like meta-data/spot/: while the instance is warned of its termination"""
    instance_action: MetadataInstanceAction = Field(alias="instance-action")
    termination_time: str = Field(alias="termination-time")


class MetadataRebalance(_Tree):
    notice_time: str = Field(alias="noticeTime")


class MetadataRecommendations(_Tree):
    rebalance: MetadataRebalance


class MetadataEvents(_Tree):
    """Like meta-data/events/recommendations/rebalance: the instance is scheduled to be replaced"""
    recommendations: MetadataRecommendations


class MetadataAction(_Tree):
    """A lifecycle action the instance waits for"""
    id: str
    lifecycle_hook_name: str = Field(alias="lifecycle-hook-name")
    lifecycle_transition: str = Field(alias="lifecycle-transition")
    expires_at: str = Field(alias="expires-at")
    for_instance: bool = Field(alias="for-instance",
                               description="The hook has no notification target: the instance completes it")


class MetadataLifecycle(_Tree):
    api_url: Optional[str] = Field(default=None, alias="api-url")
    vm_id: str = Field(alias="vm-id")
    instance_token: Optional[str] = Field(default=None, alias="instance-token",
                                          description="Reads this metadata and completes the actions of the instance")
    complete_url: Optional[str] = Field(default=None, alias="complete-url")
    actions: list[MetadataAction]


class InstanceMetadata(_Tree):
    """
    What the instance knows about itself, in the paths of the AWS instance metadata; tags: like
    meta-data/tags/instance/ (aws:autoscaling:groupName and the tags of the instance)
    """
    autoscaling: MetadataAutoscaling
    spot: Optional[MetadataSpot] = None
    events: Optional[MetadataEvents] = None
    tags: dict[str, str]
    lifecycle: MetadataLifecycle
    cloud_init: Optional[str] = Field(
        default=None, alias="cloud-init",
        description="A cloud-init part, a shell script, that installs the lifecycle helper (cloud-init guests, "
                    "lifecycle_helper of the launch template version); ovirt-ovn-metadata-agent applies it as "
                    "vendor data")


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
