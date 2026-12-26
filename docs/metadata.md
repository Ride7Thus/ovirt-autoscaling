# Metadata of the instances

An instance learns from its metadata what AWS Auto Scaling tells an EC2 instance through the
instance metadata service: the state it is heading for, the termination warning, the rebalance
recommendation, its tags, and the lifecycle actions that wait for it. Scripts in the VM poll
these values and, for example, drain the node before it goes, without any message bus.

There are three ways to get them:

| Where | What | Needs |
|---|---|---|
| `http://169.254.169.254/openstack/latest/vendor_data2.json`, key `autoscaling` | the whole tree (below) | the VM is on an OVN network with ovirt-ovn-metadata-agent and `ovirt-ovn-metadata-agent-autoscaling` on its host |
| `http://169.254.169.254/latest/meta-data/autoscaling/...`, `spot/...`, `events/recommendations/...`, `tags/instance/...` | the EC2 paths of AWS, so scripts from AWS work unchanged | as above, with an agent that has EC2 meta-data providers (its phase 4.2) |
| `GET {api_url}/v2/instances/{vm_id}/metadata` with `X-Auth-Token: <instance token>` | the whole tree | the VM reaches the API (`[API] public-url`); any network |

The lifecycle helper (below) reads the first one and falls back to the third.

## The tree

```json
{
  "autoscaling": {"group-name": "web", "target-lifecycle-state": "Terminated"},
  "tags": {"role": "frontend", "aws:autoscaling:groupName": "web"},
  "spot": {"instance-action": {"action": "terminate", "time": "2026-12-25T10:02:00Z"},
           "termination-time": "2026-12-25T10:02:00Z"},
  "events": {"recommendations": {"rebalance": {"noticeTime": "2026-12-25T09:58:00Z"}}},
  "lifecycle": {
    "api-url": "https://engine.example.com/ovirt-autoscaling-api",
    "vm-id": "6a1d3c2e-0b8f-4f43-9d55-0d9c1f6b7a10",
    "instance-token": "…",
    "complete-url": "https://engine.example.com/ovirt-autoscaling-api/v2/instances/6a1d…/complete-lifecycle-action",
    "actions": [{"id": "…", "lifecycle-hook-name": "drain", "lifecycle-transition": "autoscaling:EC2_INSTANCE_TERMINATING",
                 "expires-at": "2026-12-25T11:02:00Z", "for-instance": true}]
  },
  "cloud-init": "#!/bin/sh\n# ovirt-autoscaling: installs the lifecycle helper …"
}
```

| Key | AWS path | When |
|---|---|---|
| `autoscaling.target-lifecycle-state` | `meta-data/autoscaling/target-lifecycle-state` | always, see below |
| `tags` | `meta-data/tags/instance/` | always: the tags of the launch template version, then of the group (the group wins), and `aws:autoscaling:groupName`. The EC2 path needs `[METADATA] ec2-instance-tags=true` in the configuration of the agent (off by default) |
| `spot.instance-action`, `spot.termination-time` | `meta-data/spot/instance-action`, `spot/termination-time` | from the termination warning on (`InService:TerminationNotice`), with the time the VM goes; absent before, and when a warning is cancelled |
| `events.recommendations.rebalance.noticeTime` | `meta-data/events/recommendations/rebalance` | while the instance is scheduled to be replaced: instance refresh, maximum instance lifetime ([instance-refresh.md](instance-refresh.md)) |
| `lifecycle` | — | the API, the instance token and the open lifecycle actions of the instance |
| `cloud-init` | — | a cloud-init part that installs the lifecycle helper (below) |

`target-lifecycle-state` is what the instance is heading for, as in AWS:

| Instance | `target-lifecycle-state` |
|---|---|
| `Pending`, `Pending:Wait`, `InService` | `InService` |
| `InService:TerminationNotice`, `Terminating*`, being deleted, failed | `Terminated` |
| `EnteringStandby`, `Standby` | `Standby` |
| `Detaching` | `Detached` |

A VM that is no instance of a group gets 404 from the API; the agent then leaves the key and
the paths out.

### Lifecycle actions for the instance

`lifecycle.actions` lists the lifecycle actions that wait for the instance
([lifecycle.md](lifecycle.md)). `for-instance` is true when the hook has no notification target:
nobody is told about the action, so the instance itself completes it (or it times out with the
`default_result` of the hook). An instance completes an action with its own token:

```bash
curl -X POST -H "X-Auth-Token: $INSTANCE_TOKEN" -H 'Content-Type: application/json' \
     -d '{"lifecycle_hook_name": "drain", "result": "CONTINUE"}' "$COMPLETE_URL"
```

## The lifecycle helper

A launch template version with `lifecycle_helper: true` (the default) and cloud-init (or no
initialization) gives its instances the `cloud-init` part of the tree: a shell script. The agent
hands it to cloud-init as vendor data 2, and the module `scripts_vendor` of cloud-init (in the
default `cloud.cfg` of the distributions) runs it once per instance. It is a script and not a
`#cloud-config` part because cloud-init lets user data override vendor data: the `write_files`
or `runcmd` of a `custom_script` would replace those of the helper. A guest whose
configuration turns vendor data off (`vendor_data: {enabled: false}`) does not get the helper.
On the first boot the script installs:

| File | |
|---|---|
| `/usr/local/libexec/ovirt-asg-helper` | the helper: Python 3.6 or later, the standard library only (the python of cloud-init; `platform-python` on EL8) |
| `/etc/systemd/system/ovirt-asg-helper.{service,timer}` | it runs every 5 seconds |
| `/etc/ovirt-autoscaling/helper.conf` (0600) | the API, the VM id and the instance token, for the fallback and for completing |
| `/etc/ovirt-autoscaling/api-ca.pem` | the engine CA (`[OVIRT] ca-file` of the service), when it has one |
| `/etc/ovirt-autoscaling/hooks.d/{launching,termination-warning,rebalance,terminating}/` | the scripts, empty |

Windows (sysprep) and ignition guests get no part. Neither does a VM on a network without
ovirt-ovn-metadata-agent: install the helper with the `custom_script` of the launch template
version instead, from `ovirt_autoscaling/guest/ovirt_asg_helper.py`, with `source = api` in its
configuration and `{{ api_url }}`, `{{ vm_id }}` and `{{ instance_token }}` for the values.

Each time it looks, the helper writes `/run/ovirt-autoscaling/`:

| File | |
|---|---|
| `target-lifecycle-state`, `group-name` | always |
| `termination-time`, `instance-action` | during the termination warning |
| `rebalance` | `{"noticeTime": …}` while the instance is scheduled to be replaced |
| `metadata.json` (0600) | the whole tree |

and runs the executables of `/etc/ovirt-autoscaling/hooks.d/<event>/` in name order, once per event:

| Event | When |
|---|---|
| `termination-warning` | the termination warning starts |
| `rebalance` | the instance is scheduled to be replaced |
| `launching` | a launching lifecycle hook waits for the instance |
| `terminating` | a terminating lifecycle hook waits for the instance |

The scripts get `ASG_GROUP_NAME`, `ASG_TARGET_LIFECYCLE_STATE`, `ASG_TERMINATION_TIME`,
`ASG_REBALANCE_NOTICE_TIME`, `ASG_VM_ID`, `ASG_API_URL`, `ASG_METADATA` (the path of
`metadata.json`) and, for `launching` and `terminating`, `ASG_LIFECYCLE_TRANSITION` and
`ASG_LIFECYCLE_HOOK_NAMES`. After `launching` and `terminating` the helper completes the
actions with `for-instance`: `CONTINUE`, or `ABANDON` when a script failed. It tries again
until the API answers; actions of hooks with a notification target are left to their receiver.
`complete = false` in `helper.conf` turns completing off. The state of the helper is
`/var/lib/ovirt-asg-helper/state.json`; its log is `journalctl -u ovirt-asg-helper`.

A drain before the VM goes, as a terminating hook without a target (`heartbeat_timeout` long
enough for it):

```bash
# /etc/ovirt-autoscaling/hooks.d/terminating/10-drain (executable)
#!/bin/sh
systemctl stop my-worker.service
```

## On the hypervisors: ovirt-ovn-metadata-agent-autoscaling

The package goes on every host whose VMs should get the metadata, next to
ovirt-ovn-metadata-agent; the agent itself is not changed. It installs:

| File | |
|---|---|
| `/usr/lib/ovirt-ovn-metadata-agent/vendor-targets.d/autoscaling.conf` | a vendor data target of the agent: `vendor_data2.json["autoscaling"]` |
| `/usr/lib/ovirt-ovn-metadata-agent/ec2-meta.d/autoscaling.conf` | an EC2 meta-data provider: `autoscaling`, `spot`, `events/recommendations` and the tags (agents with phase 4.2; older ones do not read it) |
| `ovirt-ovn-metadata-agent-autoscaling.socket` | `/run/ovirt-ovn-metadata-agent-autoscaling/{vendordata,ec2}.sock`, 0660 root, enabled on installation |
| `ovirt-ovn-metadata-agent-autoscaling.service` | started by the sockets: `/usr/libexec/ovirt-ovn-metadata-agent-autoscaling/target` (python3 of the host, standard library only) |
| `/etc/ovirt-ovn-metadata-agent-autoscaling/target.conf` | where the API is and who asks it |

```bash
dnf install ovirt-ovn-metadata-agent-autoscaling
```

The service asks `GET /v2/instances/{vm_id}/metadata` with an SSO token of the engine account
of the agent (`[ENGINE] user`, `password-file` and `url` of
`/etc/ovirt-ovn-metadata-agent/ovirt-ovn-metadata-agent.conf` and its `conf.d`), and the API at
`https://<engine host>/ovirt-autoscaling-api`. `target.conf` sets another API (`[TARGET] url`,
`ca-file`) or another account (`[ENGINE]`). The account needs the role
`[AUTH] metadata-reader-role-id` of the service: ReadOnlyAdmin by default, which the agent's
account has already.

| Answer of the API | The agent gets |
|---|---|
| 200 | the tree (vendor data) or its EC2 branches; kept `cache-ttl` (5) seconds per VM |
| 404: no instance | 404: no key, no paths; kept `negative-cache-ttl` (60) seconds |
| an error, no answer | the last answer not older than `stale-ttl` (600) seconds, with a warning in the journal; else 503 and the agent leaves the target out, the rest of the metadata is served |

The service takes only `POST /` with the body of the agent (404 for other paths, 405 for other
methods, 413 above 4 KiB). Its journal (`journalctl -u ovirt-ovn-metadata-agent-autoscaling`)
holds VM ids and statuses, never tokens or answers.

## Who may read the metadata

| Token | `GET .../metadata` | `POST .../complete-lifecycle-action` |
|---|---|---|
| the instance token of the VM | yes | yes |
| the instance token of another VM | 403 (the SSO is not asked) | 403 |
| SSO token with the role `[AUTH] metadata-reader-role-id` | yes | as any user: by `[AUTH] auth-plugin` |
| SSO token of a user of the API (`[AUTH] auth-plugin`) | yes | yes |
| any other SSO token | 403 | 403 |

`metadata-reader-role-id` is checked like the `role` plugin with `[AUTH] admin-role-scope`;
empty turns readers off.

## Latency

A change reaches the VM after at most

- `[ENGINE] cache-ttl` of the agent (30 s) for `vendor_data2.json`, or the `cache-ttl` of
  `ec2-meta.d/autoscaling.conf` (5 s) for the EC2 paths,
- plus `[TARGET] cache-ttl` of the hypervisor service (5 s),
- plus the interval of the helper (5 s).

So the termination warning (`termination_notice_seconds` of the group, 120 by default) should
be 60 seconds or more when VMs act on it through `vendor_data2.json`; with the EC2 paths or the
API, 15 seconds are enough.

## Security

- The tree holds the instance token. The agent serves it only to the VM itself, which is
  identified by its port; the API serves it to the VM, to readers and to users.
- A reader (ReadOnlyAdmin by default) can read the instance tokens of all instances and so act
  as any of them: read its metadata and complete its lifecycle actions. The hypervisors are
  trusted anyway; give the role to no other account, or set a role of its own in
  `metadata-reader-role-id` and give it only to the account of the agents.
- An instance token cannot change anything but the lifecycle actions of its own VM.
- `helper.conf` and `metadata.json` in the VM are readable by root only.

## Configuration

| Where | Key | Default | |
|---|---|---|---|
| service | `[AUTH] metadata-reader-role-id` | `def0000c-0000-0000-0000-def00000000c` (ReadOnlyAdmin) | who may read the metadata of every instance; empty: nobody but users and the instances |
| service | `[API] public-url` | `https://<host of [OVIRT] url>/ovirt-autoscaling-api` | `lifecycle.api-url` and `complete-url` of the tree |
| launch template version | `lifecycle_helper` | `true` | the tree has the `cloud-init` part of the helper |
| hypervisor `target.conf` | `[TARGET] url`, `ca-file` | `https://<host of the agent's [ENGINE] url>/ovirt-autoscaling-api`, `[ENGINE] ca-file` | the API |
| hypervisor `target.conf` | `[TARGET] timeout`, `cache-ttl`, `negative-cache-ttl`, `stale-ttl` | `3`, `5`, `60`, `600` | seconds |
| hypervisor `target.conf` | `[ENGINE] url`, `user`, `password-file`, `ca-file` | those of the agent | the account the API is asked with |
| VM `helper.conf` | `source`, `imds-url`, `api-url`, `vm-id`, `instance-token`, `ca-file`, `complete` | `imds`, …, `true` | written by the `cloud-init` part |
| agent | `[METADATA] ec2-instance-tags` | `false` | `true`: the tags of the tree at `meta-data/tags/instance/` |
