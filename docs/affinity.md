# Affinity groups of a group

In AWS a group can launch its instances into a placement group. Here a group can keep its VMs on
different hosts, or on one host, with the affinity groups of oVirt. The setting is `affinity` of
the group:

| `affinity` | |
|---|---|
| `null` (default) | none |
| `{"rule": "spread"}` | the service makes an affinity group: its VMs run on different hosts |
| `{"rule": "together"}` | the same, on one host |
| `{"affinity_group_ids": ["<id>"]}` | existing affinity groups of the cluster the VMs are launched in |

With `rule`, `enforcing` makes the rule hard (default `false`, soft):

| | soft | hard (`"enforcing": true`) |
|---|---|---|
| No host satisfies the rule | The VM starts anyway, on any host | The VM does not start, its instance waits for a host |
| Migration, maintenance of a host | Possible, oVirt keeps to the rule when it can | Only to a host that satisfies the rule |

The affinity groups of a launch template version (`placement.affinity_group_ids`) are separate
from this setting. They stay as they were.

## The affinity group of the service

| | |
|---|---|
| name | `asg-<group>`; with the id of the group added when the name has characters an affinity group cannot have (a space) or is too long |
| description | `managed by ovirt-autoscaling, group <group id>` |
| members | the VMs of the group, and no others |

A VM becomes a member before its first start. On every cycle the controller makes sure that the
affinity group is as the group says; a change made in WebAdmin is set back.

| Change of the group | What happens |
|---|---|
| `rule`, `enforcing` | The affinity group changes, for the running VMs too. oVirt may migrate them to satisfy the new rule. |
| name | The affinity group is renamed. |
| the cluster of the launch template | An affinity group belongs to one cluster. A new one is made in the new cluster. The former one is renamed `asg-<group>-<8 characters>` and removed once its last VM is gone. |
| `affinity: null`, or existing affinity groups | The VMs leave it and it is removed. |
| group deleted | It is removed after the VMs. |

`GET /v2/groups/{id}/affinity-groups` lists the affinity groups the service keeps for a group.

## Existing affinity groups

The service only adds the VMs of the group and takes them out again: when the setting changes, or
when a VM is detached. It changes nothing else in them, and other VMs may be in them too.

If one of them is deleted, the group launches no VMs until the setting is corrected, because they
would run without their rule. An error in the oVirt events says so.

## A VM no host is suitable for

oVirt lets any VM join an affinity group. Only the start is refused: `There is no host that
satisfies current scheduling constraints`. The engine refuses it in the same way when the hosts
have no memory or CPUs left, and when no host of the cluster is up (`There are no hosts to use`).
A new VM would be refused too, so the controller does not delete the VM and try another one:

- The instance stays `Pending`, and `placement_reason` has the answer of the engine.
- The start is tried again without a limit. The engine logs `Failed to run VM` for every start it
  refuses, so the pause grows from 30 seconds to 10 minutes. When another instance of the group has
  left, a host has come up or the setting has changed, the next cycle of the controller tries at
  once. A change outside the group, like another VM of an existing affinity group that leaves or
  memory that is free again, is noticed after 10 minutes at most.
- The oVirt events get one warning, and the metric `group_instances{state="waiting_for_host"}`
  counts such instances (see [monitoring.md](monitoring.md)).
- `desired_capacity` stays as it is. No other VMs are created while one waits, and the policies do
  not scale out.
- A scale in removes the waiting instance first.
- When the group launches another launch template version, a smaller one for example, the waiting
  instance is deleted and one of that version is launched.

This also holds for hard rules of existing affinity groups and of those of the launch template.

During an instance refresh only a hard affinity rule makes a new instance wait. Without one its
launch fails after `vm-start-retries`, and the refresh with it: the new version may be too big for
the hosts.

### Replacing instances

With a VM of the group on every host, a replacement launched first cannot start: it needs the host
of the instance it replaces. The controller then terminates that instance first, with its notice,
hooks and load balancer drain, and the replacement starts on the host it leaves. The replacement
has been created by then, so the group is short of an instance only while that one leaves and the
new one boots.

This applies to unhealthy instances, an instance refresh and the maximum instance lifetime, also
when `min_healthy_percentage` is 100. Healthy instances leave one at a time.

Without a hard rule, when the hosts are full, only an unhealthy instance leaves before its
replacement runs. When no host is up none does, because that would not help.

An instance refresh starts no other batch while an instance waits for a host.

## Fewer hosts than instances

The answer to creating or changing a group has `warnings`. One of them says that a hard "on
different hosts" rule is used in a cluster with fewer hosts than `max_size`. The group is saved all
the same: hosts can be added later.

## Control plane nodes of Kubernetes

- Soft "on different hosts" is the safe choice: the nodes spread while there are enough hosts, and
  start in any case.
- Choose the hard rule only with at least one host more than nodes. With as many hosts as nodes, no
  host can go to maintenance: its node cannot migrate anywhere. The node of a failed host cannot
  start elsewhere either.
- When instances make way for their replacements, three nodes are two for a while. etcd keeps its
  quorum with two of three, but not if another one fails in that time.
- Create the group with `ReplaceUnhealthy` suspended, so that a storage outage does not delete the
  nodes with their etcd data ([load-balancing.md](load-balancing.md#suspended-processes)).

## Checks when a group is saved

| Check | Answer |
|---|---|
| Either `rule` or `affinity_group_ids` | 422 |
| The existing affinity groups are in the cluster of the launch template version | 422 |
| None of them is one the service keeps for an autoscaling group: it takes all other VMs out of it | 422 |
| No other affinity group of the engine is named `asg-<group>` (also when the group is renamed) | 409 |
| The engine cannot be asked | 502 / 504 |

The role `AutoscalingService` has the permit all of this needs, `manipulate_affinity_groups`.
