"""
The messages, in the formats of AWS so that consumers written for AWS read them:

- lifecycle action (AWS lifecycle hook notification), plus oVirt fields: VmName, IpAddresses,
  Tags, CompleteUrl, HeartbeatUrl and, at launch, InstanceToken;
- group notification (AWS Auto Scaling notification of an activity);
- termination warning (the EventBridge event of a Spot interruption notice);
- TEST_NOTIFICATION.

Every message has "Event" (lifecycle actions: "LifecycleTransition" instead), which is also
sent as the event header / message attribute of the channel.
"""
import uuid
from datetime import datetime, timezone

from ovirt_autoscaling import lifecycle

SERVICE = "oVirt Autoscaling"
SOURCE = "ovirt.autoscaling"


def iso(moment: datetime | None) -> str | None:
    if moment is None:
        return None
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _request_id() -> str:
    return str(uuid.uuid4())


def test_notification(now: datetime, *, group_name: str | None = None, group_id=None, hook_name: str | None = None,
                      target_name: str | None = None) -> dict:
    message = {"Service": SERVICE, "Event": lifecycle.TEST_NOTIFICATION, "Time": iso(now), "RequestId": _request_id()}
    if group_name is not None:
        message["AutoScalingGroupName"] = group_name
        message["AutoScalingGroupId"] = str(group_id)
    if hook_name is not None:
        message["LifecycleHookName"] = hook_name
    if target_name is not None:
        message["NotificationTargetName"] = target_name
    return message


def lifecycle_action(now: datetime, *, group_name: str, group_id, hook_name: str, metadata: str | None,
                     transition: str, token: str, instance_id, vm_name: str | None, ips: list[str], tags: dict,
                     api_url: str | None, heartbeat_timeout: int, expires_at: datetime,
                     instance_token: str | None = None) -> dict:
    launching = transition == lifecycle.LAUNCHING
    message = {
        "Origin": "EC2" if launching else "AutoScalingGroup",
        "Destination": "AutoScalingGroup" if launching else "EC2",
        "Service": SERVICE,
        "Time": iso(now),
        "RequestId": _request_id(),
        "LifecycleActionToken": token,
        "AutoScalingGroupName": group_name,
        "LifecycleHookName": hook_name,
        "EC2InstanceId": str(instance_id),
        "LifecycleTransition": transition,
    }
    if metadata:
        message["NotificationMetadata"] = metadata
    message.update({
        "AutoScalingGroupId": str(group_id),
        "VmName": vm_name,
        "IpAddresses": ips,
        "Tags": tags,
        "HeartbeatTimeout": heartbeat_timeout,
        "HeartbeatDeadline": iso(expires_at),
    })
    if api_url:
        message["CompleteUrl"] = f"{api_url}/v2/lifecycle-actions/{token}/complete"
        message["HeartbeatUrl"] = f"{api_url}/v2/lifecycle-actions/{token}/heartbeat"
    if launching and instance_token:
        message["InstanceToken"] = instance_token
    return message


def activity(now: datetime, event: str, *, group_name: str, group_id, activity_id, instance_id,
             vm_name: str | None, description: str, cause: str | None, status: str,
             status_message: str | None, started_at: datetime, ended_at: datetime | None) -> dict:
    return {
        "Service": SERVICE,
        "Time": iso(now),
        "RequestId": _request_id(),
        "Event": event,
        "AutoScalingGroupName": group_name,
        "AutoScalingGroupId": str(group_id),
        "ActivityId": str(activity_id) if activity_id else None,
        "Description": description,
        "Cause": cause,
        "StartTime": iso(started_at),
        "EndTime": iso(ended_at),
        "StatusCode": status,
        "StatusMessage": status_message or "",
        "Progress": 50 if status == lifecycle.IN_PROGRESS else 100,
        "EC2InstanceId": str(instance_id) if instance_id else None,
        "Details": {"VmName": vm_name},
    }


def termination_warning(now: datetime, *, group_name: str, group_id, instance_id, vm_name: str | None,
                        termination_time: datetime | None, cancelled: bool = False) -> dict:
    """The EventBridge event of an EC2 Spot interruption warning, for an instance of a group"""
    event = lifecycle.TERMINATION_WARNING_CANCELLED if cancelled else lifecycle.TERMINATION_WARNING
    detail = {
        "instance-id": str(instance_id),
        "instance-action": "none" if cancelled else "terminate",
        "AutoScalingGroupName": group_name,
        "AutoScalingGroupId": str(group_id),
        "VmName": vm_name,
    }
    if not cancelled:
        detail["termination-time"] = iso(termination_time)
    return {
        "version": "0",
        "id": _request_id(),
        "detail-type": "EC2 Instance Termination Warning" + (" Cancelled" if cancelled else ""),
        "source": SOURCE,
        "time": iso(now),
        "resources": [str(instance_id)],
        "detail": detail,
        "Event": event,
    }


def event_of(message: dict) -> str:
    return message.get("Event") or message.get("LifecycleTransition") or "unknown"
