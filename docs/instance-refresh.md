# Instance refresh and maximum instance lifetime

An instance refresh replaces the instances of a group with instances of the launch template
version the group launches, in batches, like an AWS instance refresh: to roll out a new launch
template version, or to recreate the VMs on the same one. The maximum instance lifetime of a
group replaces each instance after a fixed time in service.

Both use the same replacement as an unhealthy instance (see
[load-balancing.md](load-balancing.md#instance-maintenance-policy)). Above 100 % maximum healthy, a new instance
is launched and in service before the old one leaves. Otherwise the old one leaves first and
the group fills the gap. An instance that leaves goes the whole way: the termination notice,
the drain of its load balancer members and the terminating hooks (where a client drains what
runs in the VM, e.g. a Kubernetes node).

## Starting a refresh

```bash
curl -X POST -H "$AUTH" -H 'Content-Type: application/json' "$URL/v2/groups/$GROUP/instance-refreshes" -d '{
  "desired_configuration": {"launch_template_id": "…", "launch_template_version": "3"},
  "preferences": {"min_healthy_percentage": 100, "max_healthy_percentage": 150,
                  "instance_warmup": 120, "skip_matching": true, "auto_rollback": true}}'
```

- **`desired_configuration`** (optional): the launch template and version the group launches
  from now on.
  - It is set on the group when the refresh is created, so a scale out in the meantime also
    launches the new version.
  - The configuration from before the refresh is kept as `rollback_configuration`.
  - It is checked like the launch template of a group: 422 if the version does not exist or
    cannot name the VMs of the group.
  - Without it, the instances are replaced with the configuration the group already has.
- **409** if the group is being deleted or already has a refresh that has not ended. A group has
  at most one active refresh.
- **No launch template changes on the group** while a refresh is active: a `PATCH` of
  `launch_template_id` or `launch_template_version` returns 409. Cancel or roll back the
  refresh first.

### Preferences

| Preference | Default | |
|---|---|---|
| `min_healthy_percentage` | the group's instance maintenance policy, or 90 | % of `desired_capacity` that stays in service, 0..100 |
| `max_healthy_percentage` | the group's instance maintenance policy, or 100 | % of `desired_capacity` that may run at a time, 100..200. Above 100, new instances are launched first |
| `instance_warmup` | the group's `health_check_grace_period` | Seconds a new instance must be in service before it counts as healthy, 0..7200 |
| `skip_matching` | `false` | Leave instances that already run the target version |
| `checkpoint_percentages` | none | Ascending percentages of replaced instances to stop at; the last one is 100 |
| `checkpoint_delay` | 3600 | Seconds to wait at a checkpoint, 0..172800 |
| `auto_rollback` | `false` | If the refresh fails, roll it back. Needs `desired_configuration` |
| `scale_in_protected_instances` | `Ignore` | `Refresh`: replace them too. `Ignore`: leave them as they are. `Wait`: wait until their protection is removed |

The two percentages follow the rules of the instance maintenance policy. They cannot both be
100, and the maximum may exceed the minimum by at most 100. When only one is given, the other
comes from the group, and the pair is checked together (422).

Instances in standby are never replaced.

## How it runs

| Status | |
|---|---|
| `Pending` | Created; the controller has not picked it up yet |
| `InProgress` | Instances are being replaced |
| `Cancelling` | Cancelled; the replacements already started are finishing |
| `RollbackInProgress` | The previous configuration is restored; the instances that got the new one are replaced back |
| `Successful`, `Failed`, `Cancelled`, `RollbackSuccessful`, `RollbackFailed` | Ended |

The controller works on the refresh after the health checks and replacements of each cycle:

1. **Start.** The refresh takes the instances to replace: those serving at that moment.
   - With `skip_matching`, instances already on the target version are left out. A rollback
     always leaves them out.
   - With `Ignore`, instances protected from scale in are left out.
   - The target version is fixed at this point (a `$Latest` group gets the number it has
     now).
   - The chosen instances get `rebalance_recommended_at`. Their metadata will show it as the
     rebalance recommendation (stage 11).
   - An instance of another version that is still launching (created just before the refresh, or
     left by the one before) is deleted right away, and the group launches the target version.
     Instances protected from scale in are launched to the end, unless the preference is
     `Refresh`.
2. **Batches.** A batch starts only when nothing is launching or warming up.
   - **Warming up** means a new instance since the start of the refresh that is not yet:
     - in service (its launching hooks completed: a client waits there for what it needs, e.g.
       a Kubernetes node `Ready`) for `instance_warmup`;
     - in service in its load balancer pools and not reported `ERROR` or `OFFLINE`.
   - **Batch size** follows the same rules as the instance maintenance policy:
     - above 100 % maximum, as many new instances are launched as keep the group within
       `max_healthy_percentage` of `desired_capacity` (at least one above it);
     - otherwise, as many old instances leave as keep `min_healthy_percentage` in service
       (always one when nothing else is in flight).
   - **Cluster profile.** If it has no room to launch first, the old instance leaves first,
     with a warning in the oVirt events. `max_size` may be exceeded for the time of a batch.
   - **No free host.** Under a hard affinity rule a new instance may find no host while the old
     one runs: the old one then leaves first, one at a time
     ([affinity.md](affinity.md#replacing-instances)).
   - **Order.** Oldest instances go first. Unhealthy instances are left to their health check
     replacement.
   - **Protected instances.** With `Wait`, protected instances are skipped. When only they
     are left, the refresh waits until their protection is removed.
3. **Checkpoints.** When a batch has ended and the percentage of replaced instances reaches a
   checkpoint, the refresh waits for `checkpoint_delay`. `checkpoint_until` and `status_reason`
   say until when. A batch never goes past the next checkpoint.
4. **End.** The refresh is `Successful` (or `RollbackSuccessful`) when none of its instances
   serve any more and nothing it launched is still launching or warming up.

**Progress.** `percentage_complete` and `instances_to_update` count the chosen instances that
no longer serve. `status_reason` says what the refresh is waiting for.

**During a refresh.**
- Scale in by the scaling rules is paused.
- Scale out launches the target version.
- An old instance that has started to leave is not brought back when the group needs capacity:
  a new instance is launched instead.
- The maximum instance lifetime is not applied.

**Restart.** The state of a refresh is kept in the database: the chosen instances and the
checkpoint. A restarted controller, or another one that takes over the lease, carries on where
the refresh stopped.

### Failure and rollback

A new instance of the target version **fails the refresh** if it:
- fails to launch: the VM cannot be created or started, a launching hook is abandoned, or it
  cannot be registered in its pools;
- becomes unhealthy.

Without `auto_rollback` the refresh is `Failed`. The group keeps the new configuration, and the
instances already replaced stay.

With `auto_rollback` it goes straight to `RollbackInProgress`:
- the group gets its `rollback_configuration` back;
- the instances not on that configuration are replaced in batches, with the same preferences;
- if a rollback fails in turn, it is `RollbackFailed`.

```bash
curl -X POST -H "$AUTH" "$URL/v2/instance-refreshes/$REFRESH/rollback"
```

Like `RollbackInstanceRefresh`, the rollback can also be asked for while the refresh is
`Pending` or `InProgress`. A refresh without `desired_configuration` has nothing to roll back to
(409).

### Cancel

```bash
curl -X POST -H "$AUTH" "$URL/v2/instance-refreshes/$REFRESH/cancel"
```

- A `Pending` refresh is `Cancelled` right away.
- An `InProgress` one is `Cancelling` until the replacements already started have finished
  (launched and warmed up), then `Cancelled`.
- Another status gives 409.
- The configuration of the group stays the new one: a rollback puts it back.
- Deleting a group cancels its refresh.

### History

`GET /v2/groups/{id}/instance-refreshes` lists the refreshes of a group, newest first (at most
50). `GET /v2/instance-refreshes/{id}` reads one.

## Maximum instance lifetime

`max_instance_lifetime` of a group is the number of seconds an instance may be in service before
it is replaced: 86400 (one day) to 31536000 (one year). `0` or `null` means no limit; `0` is
stored as `null`.

How the controller applies it each cycle:
- **Which instances.** Instances in service longer than the lifetime get
  `rebalance_recommended_at`.
- **Batches.** They are replaced by the group's instance maintenance policy (90 / 100 without
  one), oldest first. A batch starts only when nothing is launching and no instance is in its
  health check grace period.
- **Skipped instances.** Unhealthy instances are left to their health check, protected ones are
  not replaced, and nothing happens while an instance refresh is active, or while an unhealthy
  instance is kept because `ReplaceUnhealthy` is suspended
  ([load-balancing.md](load-balancing.md#suspended-processes)).

The activities of the group say why an instance left: "…because it reached its maximum
instance lifetime" or "…in response to instance refresh <id>".
