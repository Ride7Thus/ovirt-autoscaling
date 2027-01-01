# Lifecycle of instances, hooks and notifications

What happens to an instance between its launch and its deletion, and how your own code takes
part, after AWS EC2 Auto Scaling: lifecycle hooks, notifications of a group, the termination
notice (as the two-minute warning of a Spot interruption), scale-in protection, detaching and
the activity journal of a group.

## States

```
Pending ──► [Pending:Wait] ──► InService
                                   │
                                   ▼
               [InService:TerminationNotice]   the VM still works; may be cancelled
                                   │
                                   ▼
            Terminating ──► [Terminating:Wait] ──► Terminating:Proceed ──► deleted
```

| `lifecycle_state` | |
|---|---|
| `Pending` | the VM is created, started, and waited for until it has an IP address; with `placement_reason` no host is suitable for it yet ([affinity.md](affinity.md#a-vm-no-host-is-suitable-for)) |
| `Pending:Wait` | launching hooks have actions that are not completed |
| `InService` | counts towards `desired_capacity` |
| `InService:TerminationNotice` | warned of its termination at `termination_time`; the VM still works but no longer counts |
| `Terminating` | leaving: its load balancer members drain, then terminating hooks are started |
| `Terminating:Wait` | terminating hooks have actions that are not completed |
| `Terminating:Proceed` | the VM is deleted, then its load balancer members |
| `EnteringStandby`, `Standby` | taken out of service via the API, see [load-balancing.md](load-balancing.md#standby) |
| `Detaching` | leaving the group via the API while its load balancer members drain |

`status` keeps `failed` (the watchdog deletes the instance, the group gets a replacement),
`terminating` (from the termination notice on), `standby` and `detaching`; none of them count
towards `desired_capacity`. A `failed` instance goes to `Terminating:Proceed` directly, without
notice and hooks.

## Lifecycle hooks

A hook makes the group wait at a transition until something completes its lifecycle action,
e.g. a configuration management run after the launch, or saving data before the termination.

| Field | |
|---|---|
| `name` | unique in the group: letters, digits, `-`, `_`, `.`, `/`, up to 255 characters |
| `transition` | `autoscaling:EC2_INSTANCE_LAUNCHING` or `autoscaling:EC2_INSTANCE_TERMINATING` |
| `default_result` | `CONTINUE` or `ABANDON` (default): the result when the action times out |
| `heartbeat_timeout` | 30..7200 s (default 3600): how long the action waits for a completion or a heartbeat |
| `notification_target_id` | where the message of an action goes; without one, the action is found via the API |
| `notification_metadata` | up to 1023 characters passed on in the message |

`POST /v2/groups/{id}/lifecycle-hooks` creates a hook and sends `autoscaling:TEST_NOTIFICATION`
to its target. A hook applies to the instances that reach its transition after it was created.
Deleting a hook completes its open actions: launching ones with `ABANDON`, terminating ones
with `CONTINUE`.

### Lifecycle actions

At the transition the instance gets one action per hook of the transition and waits in
`Pending:Wait` or `Terminating:Wait` until all of them are completed:

| Result | Launching | Terminating |
|---|---|---|
| `CONTINUE` | when all actions continue: `InService` | `Terminating:Proceed` once all are completed |
| `ABANDON` | the instance is terminated at once (no notice, no terminating hooks); the group launches a replacement | the other actions are completed too; `Terminating:Proceed` |

- An action times out `heartbeat_timeout` seconds after its start or its last heartbeat; the
  `default_result` of its hook applies (`completed_by: timeout`).
- An action lasts at most 100 × `heartbeat_timeout` or 48 hours, whichever is shorter; a
  heartbeat does not extend it past that.
- The token of an action is the right to complete it: the two paths below take no SSO token.

| Path | |
|---|---|
| `POST /v2/lifecycle-actions/{token}/complete` `{"result": "CONTINUE"}` | completes the action; 404 for an unknown token, 409 for a completed one |
| `POST /v2/lifecycle-actions/{token}/heartbeat` | the action waits `heartbeat_timeout` from now (409 when completed) |
| `GET /v2/instances/{vm_id}/lifecycle-actions` | the actions of an instance (SSO token) |
| `POST /v2/instances/{vm_id}/complete-lifecycle-action` `{"result": ..., "lifecycle_hook_name": ...}` | as AWS CompleteLifecycleAction by instance id (SSO token); the hook name is needed while several actions are open |

From inside the VM, with the URL of the message:

```bash
curl -X POST -H 'Content-Type: application/json' -d '{"result": "CONTINUE"}' "$COMPLETE_URL"
```

### The message of an action

The fields of an AWS lifecycle hook notification, plus the ones of oVirt:

```json
{
  "Origin": "EC2", "Destination": "AutoScalingGroup",
  "Service": "oVirt Autoscaling",
  "Time": "2026-12-26T12:00:00.000Z",
  "RequestId": "…",
  "LifecycleActionToken": "…",
  "AutoScalingGroupName": "web",
  "LifecycleHookName": "configure",
  "EC2InstanceId": "<VM id>",
  "LifecycleTransition": "autoscaling:EC2_INSTANCE_LAUNCHING",
  "NotificationMetadata": "…",
  "AutoScalingGroupId": "<group id>",
  "VmName": "web-1a2b3c",
  "IpAddresses": ["10.0.0.5"],
  "Tags": {"team": "web"},
  "HeartbeatTimeout": 3600,
  "HeartbeatDeadline": "2026-12-26T13:00:00.000Z",
  "CompleteUrl": "https://engine.example.com/ovirt-autoscaling-api/v2/lifecycle-actions/…/complete",
  "HeartbeatUrl": "https://engine.example.com/ovirt-autoscaling-api/v2/lifecycle-actions/…/heartbeat",
  "InstanceToken": "…"
}
```

A terminating action has `"Origin": "AutoScalingGroup", "Destination": "EC2"` and no
`InstanceToken`. `CompleteUrl` and `HeartbeatUrl` are built from `[API] public-url`. A message
not delivered (see *Delivery*) is sent again after a restart of the controller.

## The termination notice

When the group shrinks (scaling rules, `set-desired-capacity`, a graceful `DELETE` of an
instance), a serving instance is not terminated at once:

1. It goes to `InService:TerminationNotice` with `termination_time = now +
   termination_notice_seconds` of the group (default 120; 0 turns the notice off, otherwise
   60..3600). It no longer counts towards `desired_capacity`, but the VM keeps working.
2. `autoscaling:EC2_INSTANCE_TERMINATION_WARNING` goes to the targets of the group that
   subscribed to it, in the format of the EventBridge event of a Spot interruption warning.
3. At `termination_time` the termination goes on: terminating hooks, drain, deletion. The time
   is stored with the instance, so a restart of the controller or a new leader keeps it.

While the notice runs, the termination is cancelled when the group needs the capacity again
(the instance is back `InService`, no new VM is created) and
`autoscaling:EC2_INSTANCE_TERMINATION_WARNING_CANCELLED` is sent. A termination requested via
the API is never cancelled: the group launches a replacement instead.

```json
{
  "version": "0",
  "id": "…",
  "detail-type": "EC2 Instance Termination Warning",
  "source": "ovirt.autoscaling",
  "time": "2026-12-26T12:00:00.000Z",
  "resources": ["<VM id>"],
  "detail": {
    "instance-id": "<VM id>",
    "instance-action": "terminate",
    "termination-time": "2026-12-26T12:02:00.000Z",
    "AutoScalingGroupName": "web",
    "AutoScalingGroupId": "<group id>",
    "VmName": "web-1a2b3c"
  },
  "Event": "autoscaling:EC2_INSTANCE_TERMINATION_WARNING"
}
```

The cancelled event has `"detail-type": "EC2 Instance Termination Warning Cancelled"`,
`"instance-action": "none"` and no `termination-time`.

## Which instance leaves

When the group shrinks, the controller takes, in this order:

1. never an instance `protected_from_scale_in` (a warning in the oVirt events when the group
   cannot shrink because of it);
2. first the instances launched with another launch template version than the one the group
   launches now;
3. then the lowest load (see *Metrics* in the README), then the oldest.

`POST /v2/instances/{vm_id}/set-protection` `{"protected_from_scale_in": true}` protects an
instance; `new_instances_protected_from_scale_in` of the group protects the ones it launches.
The protection holds against scale in only: an instance removed via the API, a failed one or
one of a deleted group is terminated anyway.

## Removing and detaching an instance

`DELETE /v2/instances/{vm_id}`:

| Query parameter | `true` | `false` (default) |
|---|---|---|
| `force` | the VM is deleted at once: no notice, no drain, no hooks; open actions are abandoned | the whole path: notice (a serving instance), drain of the load balancer members, terminating hooks |
| `decrement_desired_capacity` | the group shrinks by one (409 at `min_size`) | the group launches a replacement |

`POST /v2/instances/{vm_id}/detach` `{"decrement_desired_capacity": false}` takes an instance out
of its group, as AWS DetachInstances: the VM keeps running in oVirt, the group forgets it (no
hooks, no `EC2_INSTANCE_TERMINATE`). Only an `InService` instance can be detached (409
otherwise); with `decrement_desired_capacity` the group shrinks (409 at `min_size`), without it
the group launches a replacement. An instance that is a member of load balancer pools is
`Detaching` first: its members take no new connections for the deregistration delay and are
deleted, then the instance leaves and the detach activity ends.

### Removals without terminating hooks

The service does nothing to what runs in a VM: a client that has to prepare an instance before
it goes (drain a Kubernetes node, hand over its data) does that in a terminating hook. These
removals do not wait for one; the `autoscaling:EC2_INSTANCE_TERMINATE` notification of the
group (`Cause` tells why) still comes once the VM is deleted, so the client can clean up after
it:

| Removal | Terminating hooks | Notice and drain of the members |
|---|---|---|
| scale in or instance refresh, of an instance that has not been in service yet | no | no |
| scale in, `set-desired-capacity`, `DELETE` without `force`, instance refresh, maximum instance lifetime, an `Unhealthy` instance (the `ovirt` or `lb` health check, `set-health`) | yes | yes |
| `DELETE /v2/instances/{vm_id}?force=true` | no (open actions are abandoned) | no |
| the deletion of the group | no | no |
| a `failed` instance (its launch failed, or it was stuck) | no | no |
| a VM gone from oVirt (deleted outside the service): the instance is removed from the database | no | no |

A VM that is down is first `Unhealthy`: it is replaced the whole way, hooks included; the hook
of such a VM can be completed at once. `TERMINATE_ERROR` comes when a deletion fails (it is
retried).

### Disks of a deleted VM

Only the disks a VM was created with (the clones of its template disks, `disk_size_gb`
included) are deleted with it, as `DeleteOnTermination` of the root volume in AWS. Every disk
attached later, by hand or by a CSI driver, is detached once the VM is down, right before it
is deleted, and stays in oVirt. This holds for every removal above, `force` and the deletion of
the group included. The detached disks (name and id) are in the log of the service, in the
`status_message` of the terminate activity and in the oVirt event of the deletion.

When a disk cannot be detached, or the disks of the VM cannot be read, the VM is not deleted:
`TERMINATE_ERROR` comes, a warning with the error of the engine goes to the oVirt events of the
VM (again at most every `[CONTROLLER] notification-throttle-seconds` while it fails) and the
deletion is retried on the next cycle. The engine refuses to
detach a disk that is in a snapshot of the VM ("The disk is already configured in a snapshot"):
delete the snapshots of the VM, and the next attempt deletes it.

The engine deletes a VM also when it cannot delete its disks (their storage domain is not
active): the disks stay, attached to nothing and `illegal`. The service deletes them then, and
the instance stays in the database until they are gone: `TERMINATE_ERROR` comes, a warning with
the error goes to the oVirt events, the deletion is retried on every cycle. Such an instance
takes no place in the group nor in the cluster profile: its replacement is launched at once. A
disk of the VM in another status was detached from it by hand and stays. This also holds for a
VM deleted outside the service.

The service records the disks of a VM when it creates it (since 2.1.1). For a VM created by an
earlier version a disk goes with it only when it is surely a clone of its template: an image
disk, not shareable, named like a disk of the template of its launch template version (the
engine gives a clone that name) and the only disk of the VM with that name. Every other disk
stays, also the boot disk when the template is gone: delete such disks by hand.

## Notifications of a group

A group sends the events it is subscribed to, per target, like AWS
PutNotificationConfiguration:

| Event | When |
|---|---|
| `autoscaling:EC2_INSTANCE_LAUNCH` | an instance is in service |
| `autoscaling:EC2_INSTANCE_LAUNCH_ERROR` | a launch failed or was abandoned |
| `autoscaling:EC2_INSTANCE_TERMINATE` | a VM was deleted |
| `autoscaling:EC2_INSTANCE_TERMINATE_ERROR` | the deletion of a VM failed (sent once; it is retried) |
| `autoscaling:EC2_INSTANCE_TERMINATION_WARNING` | the termination notice started |
| `autoscaling:EC2_INSTANCE_TERMINATION_WARNING_CANCELLED` | the termination notice was cancelled |

`PUT /v2/groups/{id}/notifications/{target_id}` `{"events": [...]}` subscribes (and sends
`autoscaling:TEST_NOTIFICATION`), `DELETE` unsubscribes, `GET /v2/groups/{id}/notifications`
lists. The messages of the events but the warnings have the fields of AWS (`Event`,
`AutoScalingGroupName`, `ActivityId`, `Description`, `Cause`, `StartTime`, `EndTime`,
`StatusCode`, `StatusMessage`, `Progress`, `EC2InstanceId`, `Details`).

## Notification targets

Targets are shared by groups and hooks: `/v2/notification-targets` (`GET`, `POST`; `GET`,
`PATCH`, `DELETE` by id, 409 while a hook or a group uses it). `POST .../{id}/test` sends
`autoscaling:TEST_NOTIFICATION` once and returns `{"delivered": ..., "error": ...}`.

`secret` is write-only: the answers carry `secret_set`. In a `PATCH`, a secret left out is
kept and `""` removes it. It is stored encrypted with the key of the service host (README,
*Secrets in the database*); without the key a request with a secret answers 503.

| `type` | Fields | |
|---|---|---|
| `webhook` | `url` (http/https), `secret` (optional), `verify_tls`, `ca_file` | `POST` of the JSON; any 2xx answer is a delivery |
| `sns` | `topic_arn`, `region`, `endpoint_url`, `access_key_id` + `secret` | Publish; message attribute `Event` |
| `sqs` | `url` of the queue, `region`, `endpoint_url`, `access_key_id` + `secret` | SendMessage; message attribute `Event`; a `.fifo` queue gets the group name as `MessageGroupId` |
| `amqp` | `url` (`amqp://user@host:5672/vhost` or `amqps://`, without password), `secret` (the password), `exchange` (empty: the default exchange), `routing_key` | persistent, publisher confirms, mandatory: a message no queue takes is not delivered; header `event` |

Without `access_key_id` the SNS and SQS clients use the default credentials of botocore
(environment, `~/.aws`). `endpoint_url` points them at LocalStack or another compatible
service.

### Webhook signature

With a secret, every request is signed, so the receiver can check it came from the service and
was not replayed:

| Header | |
|---|---|
| `X-Autoscaling-Event` | the event, e.g. `autoscaling:EC2_INSTANCE_LAUNCHING` |
| `X-Autoscaling-Timestamp` | Unix seconds of the request |
| `X-Autoscaling-Signature` | `sha256=` + hex HMAC-SHA256, with the secret, of `<timestamp>.<body>` |

```python
import hashlib, hmac, time

def verify(secret: bytes, headers, body: bytes, tolerance=300) -> bool:
    timestamp = headers["X-Autoscaling-Timestamp"]
    if abs(time.time() - int(timestamp)) > tolerance:
        return False
    expected = hmac.new(secret, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(headers["X-Autoscaling-Signature"], f"sha256={expected}")
```

### Delivery

A message is sent in the background; `[NOTIFICATIONS] retries` failed attempts are retried
after 2, 10, 30, 60, 120 s (then every 120 s), each attempt with `[NOTIFICATIONS] timeout`.
A message of a lifecycle action not delivered in the end is sent again by the next leader
after a restart; the action times out anyway after `heartbeat_timeout`.

## Instance token

Every instance gets a token at its launch, in the launching message (`InstanceToken`) and in
the `custom_script` of its launch template version as `{{ instance_token }}`, with the API as
`{{ api_url }}`:

```yaml
#cloud-config
write_files:
  - path: /etc/ovirt-autoscaling/instance
    permissions: "0600"
    content: |
      API_URL={{ api_url }}
      INSTANCE_TOKEN={{ instance_token }}
```

The token gives the VM access to its own metadata (the termination notice, the lifecycle
state: `GET /v2/instances/{vm_id}/metadata`) and lets it complete its own lifecycle actions
(`POST /v2/instances/{vm_id}/complete-lifecycle-action`), see [metadata.md](metadata.md). A
hook without a notification target is meant for the instance: its lifecycle helper runs the
scripts of `hooks.d/launching` or `hooks.d/terminating` and completes the action.

## Activities

`GET /v2/groups/{id}/activities?limit=100` lists what happened to the instances of a group,
newest first: `launch`, `terminate` and `detach`, with `status` `InProgress`, `Successful`,
`Failed` or `Cancelled` (a termination notice that was cancelled), `cause`, `started_at` and
`ended_at`. Activities older than `[CONTROLLER] activity-retention-days` (42) are deleted.

`GET /v2/activities?limit=100` lists those of all groups, also newest first. The activities of a
deleted group are deleted with it.

## Configuration

| Section | Key | Default | |
|---|---|---|---|
| `API` | `public-url` | `https://<host of [OVIRT] url>/ovirt-autoscaling-api` | the API as VMs and receivers reach it: `CompleteUrl`, `{{ api_url }}` |
| `NOTIFICATIONS` | `timeout` | `10` | seconds per delivery attempt |
| `NOTIFICATIONS` | `retries` | `5` | further attempts after a failed one |
| `CONTROLLER` | `activity-retention-days` | `42` | how long activities are kept |
