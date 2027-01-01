# Load balancers, health and replacement of instances

The instances of a group are members of load balancer pools of ovirt-provider-ovn (its Octavia
v2 API), like the target groups of an AWS Auto Scaling group: an instance is registered before
it is in service and leaves its pools before it goes away. Health checks find instances that do
not work; they are replaced by the instance maintenance policy of the group, which
`set-health` uses as well. Standby takes an instance out of service without deleting it.

## The provider

The service asks the Keystone v2.0 of ovirt-provider-ovn for a token
(`POST /v2.0/tokens` with an engine user and password) and finds the Octavia
(`load-balancer`) and networking (`network`) endpoints in its catalog. The provider needs
`[PROVIDER] octavia-port` (9876 by default; 0 turns Octavia off).

```ini
[LOAD_BALANCING]
# by default https://<host of [OVIRT] url>:35357/v2.0
keystone-url = https://engine.example.com:35357/v2.0
# by default the [OVIRT] account
username = autoscaling@internal
password = secret
```

The user needs what the provider's authorization plugin asks of it (by default the SuperUser
role, as for the controller). Without this configuration groups cannot be given pools (502)
and the controller logs that the pools of a group are not served.

## Pools of a group

```bash
curl -X POST -H "$AUTH" -H 'Content-Type: application/json' "$URL/v2/groups/$GROUP/load-balancers" \
  -d '{"pool_id": "…", "protocol_port": 8080, "deregistration_delay": 120}'
```

| Field | |
|---|---|
| `pool_id` | the pool (it has to exist: 422 otherwise) |
| `protocol_port` | the port of the members; a group may use one pool with several ports |
| `subnet_id` | the subnet of the member addresses; by default the VIP subnet of the load balancer |
| `deregistration_delay` | seconds a leaving member takes no new connections before the VM goes on (300; 0..3600) |

The answer has `warnings`, e.g. when the VMs of the launch template version have no NIC on the
network of the subnet: the engine API does not tell which provider network a vNIC profile is on,
so only the network name is compared. `PATCH /v2/load-balancer-attachments/{id}` changes the
delay; `DELETE` makes the attachment `Removing`: its members drain for the delay, are deleted,
then the attachment is. `GET .../members` lists the members with their `operating_status`.

### Members

The member of an instance has the address of its VM in the subnet: the controller lists the
vNICs of the VM in the engine and asks the provider for their ports
(`/v2.0/ports?device_id=<vNIC id>`: the engine creates the provider port of a vNIC with its id
as `device_id`). A port with several fixed IPs (ovirt-provider-ovn 1.5.0 and later) gives its
first address in the subnet, the one the VM gets by DHCP. Each member is created, changed and deleted on its own
(`POST`, `PUT`, `DELETE` of one member: never the `PUT` of all members of a pool), so pools
shared with other members are safe. The members of the service have the tags
`ovirt-autoscaling`, `asg:<group id>` and `instance:<VM id>`; the service only ever touches
members with the tag of the group.

Every cycle the controller reconciles the members of a group:

- instances in service (also during their termination notice) are members of every pool of
  the group: pools added later get the instances that are there already;
- members of instances that are gone are deleted;
- members with the tags of the group the service does not know of are deleted, members it knows
  of that are gone are created again;
- the `operating_status` of every member is stored (for the `lb` health check and the GUI).

## Launch and termination

```
Pending ──► [Pending:Wait] ──► registered in the pools ──► InService
```

A new instance is registered once its launching hooks are completed. A port without an address
yet is retried until `[LOAD_BALANCING] register-timeout` (300 s); then the instance fails and is
replaced.

The termination of an instance (scale in, `DELETE` without `force`, a replacement):

1. the termination notice of the group: the VM still serves traffic (cancelled if the group
   needs the capacity again);
2. its members get `admin_state_up=false`: the provider takes them out of the load balancer
   VIPs, new connections go to the other members, open ones go on (conntrack);
3. the deregistration delay of each pool;
4. the terminating lifecycle hooks (a client drains what runs in the VM there);
5. the VM is deleted;
6. its members are deleted.

The termination can be cancelled only before step 2. The state of the drain is in the database
(`drain_until` of the member), so a restart of the controller or a new leader goes on where it
was. `DELETE ...?force=true` deletes the VM at once and its members after it, without draining.

The drain relies on the conntrack entries of OVN (`ct_lb_mark`): checked with OVN 24.03 by the
integration test `test_lb_member_drain.py` of ovirt-provider-ovn. A connection opened before
step 2 stays with its member even after the member is deleted, and ends when one side closes it
or the VM goes away; new connections reach the other members about a second after step 2. This
holds while the load balancer has no `options:ct_flush=true` (the provider never sets it, OVN
defaults to false): with it, open connections are reset already at step 2.

### Clients in the VIP subnet

Since ovirt-provider-ovn 1.4.0 clients in the subnet of the VIP reach the load balancer, also
the members themselves and other instances of the groups: the VIP port gets the address
`unknown`, so the router of the subnet answers ARP for the VIP. The VIP subnet needs a router for
that, as for clients elsewhere. The provider gives `unknown` to the VIP ports of existing load
balancers when it starts.

With earlier versions a client in the subnet of the VIP does not reach it (on OVN 24.03, after
the DNAT the switch sends the packet to the unbound VIP port); clients in another subnet behind
the same router and clients through a floating IP on the VIP work. There, put the VIP in a subnet
of its own when the clients are in the subnet of the members.

### Security groups of the members

OVN load balancers keep the address of the client, so the security groups of the members (the
ports of the VMs, see [networks.md](networks.md)) must let in the clients of the VIP and the
health monitor of the pool; check the rules of the groups, also those of the default group of
the provider when a NIC has none.

## Health checks

Every `[CONTROLLER] health-check-interval` (30 s) the controller checks the instances in service
of a group whose `health_check_grace_period` (300 s after they went in service) is over:

| `health_check_type` | Unhealthy when |
|---|---|
| `ovirt` (default) | the VM is `down`, `paused`, `suspended` or `not_responding` on two checks in a row, or `unknown` for `[CONTROLLER] unknown-vm-timeout` (600 s) |
| `lb` | as `ovirt`, or the health monitor of one of its pools reports its member in `ERROR` |

`unknown` means that the engine does not reach the host of the VM. The VM may well be running, and
all VMs of the host get this status at once, so a short loss of the connection must not replace
them. The time starts again when the VM is seen in another state or the engine does not answer. If
the host is really lost, its VMs are replaced after this time; with power management the engine
fences the host, its VMs become `down`, and two checks are enough. `0` treats `unknown` like
`down`. The `lb` health check does not wait: a member in `ERROR` is unhealthy whatever the engine
says.

`lb` needs a health monitor on the pool and `ovn-sb-remote` in the provider configuration (the
member status comes from the OVN southbound database); `NO_MONITOR` counts as healthy, and a
pool without a monitor is logged once. An unhealthy instance gets `health_status: Unhealthy` with
`health_status_reason` and is replaced.

`POST /v2/instances/{vm_id}/set-health`, like AWS SetInstanceHealth:

- `{"health_status": "Unhealthy"}` replaces the instance like a failed check: the way to say
  "replace this VM". Only an instance in service; during its grace period 409 unless
  `"should_respect_grace_period": false`. Scale-in protection does not prevent it.
- `{"health_status": "Healthy"}` takes it back until the replacement has started (409 after).

Both are among the events of the VM in oVirt, like a failed health check. `health_status_source`
says who marked the instance: `health_check` or `api`.

## Suspended processes

Replacing an unhealthy VM is wrong when its data matters more than its health. Say the storage
hangs for two minutes: oVirt pauses every VM on it, and a group of three Kubernetes control plane
nodes deletes all of them, with their etcd data, although they would have run on. Such a group is
created with the replacement suspended, like AWS SuspendProcesses:

```json
{"name": "masters", "suspended_processes": [{"process": "ReplaceUnhealthy", "reason": "etcd"}]}
```

Later, `POST /v2/groups/{id}/suspend-processes` `{"processes": ["ReplaceUnhealthy"], "reason": "..."}`
and `POST /v2/groups/{id}/resume-processes` `{"processes": ["ReplaceUnhealthy"]}`. Without
`processes` they mean all of them, and a repeated request is no error. The group shows them in
`suspended_processes`, each with its `reason` and `suspended_at`.

| Process | While it is suspended |
|---|---|
| `ReplaceUnhealthy` | an unhealthy instance stays `InService` with `health_status: Unhealthy` |
| `HealthCheck` | the instances are not checked; only `set-health` changes their health, and one it marks is replaced |

The other processes of AWS are not supported (422).

While `ReplaceUnhealthy` is suspended:

- The health checks go on. An instance that a check marked is `Healthy` again after two good checks
  in a row. The mark of `set-health` stays until `set-health` takes it back.
- A replacement that has started goes on. One that waits for a host (a hard affinity rule,
  [affinity.md](affinity.md)) is cancelled: it would get a host only once the unhealthy
  instance has left.
- The removal of an instance via the API and the launch of another one for it, the scaling and the
  removal of the group work as always.
- An instance refresh replaces the unhealthy instances too, before the healthy ones.
- The maximum instance lifetime takes no instance out while an unhealthy one is in service.
- The oVirt events get a warning while there are unhealthy instances, and the metric
  `group_suspended_processes` is 1.

After `resume-processes` the instances are checked at once. Those that work are not replaced; the
others are, by the instance maintenance policy.

## Instance maintenance policy

`instance_maintenance_policy` of a group decides how instances are replaced (unhealthy ones, and
in stage 10 instance refresh), like the AWS policy:

| | |
|---|---|
| `null` (default) | every unhealthy instance is terminated first; the capacity drops until the replacements are in service |
| `max_healthy_percentage` > 100 | launch before terminate: a replacement (`replacement_of` = the old VM) is launched, registered and in service, then the old instance takes the termination path above. At most `max(desired + 1, desired × max / 100)` instances run at a time |
| `max_healthy_percentage` = 100 | terminate first, as many at a time as keep `desired × min / 100` (rounded up) in service, but one when nothing else is being replaced or launched |

`min_healthy_percentage` is 0..100, `max_healthy_percentage` 100..200, at most 100 apart and not
both 100. The cluster profile bounds launch-before-terminate: without room for one more VM the
instance is terminated first, with a warning in the oVirt events. A replacement does not count
towards `desired_capacity` until it is in service; it then takes the place of the instance it
replaces in one transaction. The state is in the database (`health_status`, `replacement_of`),
so a restart of the controller goes on with the replacement.

## Standby

`POST /v2/instances/{vm_id}/enter-standby` `{"decrement_desired_capacity": false}`, like AWS
EnterStandby: an instance in service stops serving and counting but keeps running in the group.
With members it is `EnteringStandby` while they drain for the delay and are deleted, then
`Standby`. With `decrement_desired_capacity` the group shrinks by one (409 at `min_size`),
without it the group launches a replacement.

`POST /v2/instances/{vm_id}/exit-standby` raises `desired_capacity` by one (409 at `max_size`);
the instance is `Pending` until it is registered in the pools again, then `InService` (and its
health check grace period starts again). Both write `enter_standby` / `exit_standby` activities.
