# Monitoring

The service reports about itself at two addresses:

- `GET /healthz`: 200 while the main loop of the controller runs, 503 otherwise. For probes.
- `GET /metrics`: metrics in the Prometheus text format. For Prometheus, dashboards and alerts.

These are the metrics *of the service*. The CPU and RAM metrics the scaling policies read come
from the metrics source (`[METRICS] source`, see the README) and are not exported here, except
for the value each policy got at its last evaluation.

## Scraping

A Prometheus on the engine host reads the service directly:

```yaml
scrape_configs:
  - job_name: ovirt-autoscaling        # the alert rules expect this name
    static_configs:
      - targets: ["127.0.0.1:8098"]
```

A Prometheus elsewhere goes through the Apache of the engine:

```yaml
scrape_configs:
  - job_name: ovirt-autoscaling
    scheme: https
    metrics_path: /ovirt-autoscaling-api/metrics
    tls_config:
      ca_file: /etc/prometheus/engine-ca.pem
    authorization:                     # only with [API] metrics-token
      credentials_file: /etc/prometheus/ovirt-autoscaling.token
    static_configs:
      - targets: ["engine.example.com:443"]
```

### Access

By default `/metrics` is open, like `/healthz`. Anyone who reaches the engine over HTTPS can then
read the names of the groups and notification targets, the group sizes and the policy
thresholds. To close it, set a token of your own and restart the service:

```ini
# /etc/ovirt-autoscaling/conf.d/40-metrics.conf, root:ovirt-autoscaling, mode 0640
[API]
metrics-token = <a long random string>
```

Requests then need `Authorization: Bearer <token>`; without it the answer is 401. The token
opens nothing but `/metrics`, and tokens of the engine SSO are not accepted there.

## Metrics

All names start with `ovirt_autoscaler_`, left out in the tables.

### Service

| Metric | Type | Labels | |
|---|---|---|---|
| `build_info` | gauge | `version` | Always 1; the label is the version of the service |
| `up` | gauge | | 1 while the main loop is alive and recent, the same as `/healthz` |
| `leader` | gauge | | 1 on the service that holds the controller lease |
| `last_loop_timestamp_seconds` | gauge | | When the main loop last completed; 0 before the first time |
| `background_tasks` | gauge | | Launches, deletions and evaluations in progress |
| `request_duration_seconds` | histogram | `service` | Requests to `engine`, `provider` (ovirt-provider-ovn), `prometheus`, `dwh`; every attempt counts |
| `request_errors_total` | counter | `service`, `reason` | Failed requests. `reason` is the HTTP status, `timeout`, `connection` or `error` |
| `notifications_total` | counter | `target`, `type`, `result` | Messages to notification targets: `delivered`; `retried`, a failed attempt that is repeated; `failed`, given up |

Not counted as errors: a 404, which only means that the object is gone, and the 401 with which
the provider reports an expired token (the service gets a new one).

### Groups

| Metric | Type | Labels | |
|---|---|---|---|
| `group_desired_capacity` | gauge | `group` | Desired capacity |
| `group_min_size` | gauge | `group` | Minimum size |
| `group_max_size` | gauge | `group` | Maximum size |
| `group_capacity_limit` | gauge | `group` | How many instances the group can really have: `max_size`, or fewer when the cluster profile holds fewer |
| `group_instances` | gauge | `group`, `state` | Instances by state, see below |
| `group_suspended_processes` | gauge | `group`, `process` | 1 while `HealthCheck` or `ReplaceUnhealthy` of the group is suspended ([load-balancing.md](load-balancing.md#suspended-processes)), else 0 |
| `group_oldest_launch_age_seconds` | gauge | `group` | Age of the oldest VM that is not in service yet, not counting those that wait for a host; 0 when there is none |
| `group_last_evaluation_timestamp_seconds` | gauge | `group` | When the group was last evaluated |
| `group_refresh_progress_percent` | gauge | `group`, `status` | Progress of the active instance refresh; absent without one |
| `actions_total` | counter | `group`, `action` | `scale_up`, `scale_down` (by the policies), `instance_created`, `instance_deleted` |
| `failures_total` | counter | `group`, `operation` | Failed operations, see below |
| `launch_duration_seconds` | histogram | `group` | From the record of the created VM until it is in service |
| `refreshes_total` | counter | `group`, `status` | Ended instance refreshes: `Successful`, `Failed`, `Cancelled`, `RollbackSuccessful`, `RollbackFailed` |

The `state` of `group_instances`. The states overlap, so do not add them up:

| `state` | Instances |
|---|---|
| `serving` | that count towards the desired capacity, including those still being created |
| `provisioned` | serving and launched |
| `pending` | serving and still launching |
| `draining` | on their way out: termination notice, drain, terminating hooks |
| `failed` | whose launch failed |
| `unhealthy` | provisioned, but marked unhealthy; they are going to be replaced, unless `ReplaceUnhealthy` is suspended |
| `standby` | in standby |
| `replacing` | launched to replace another instance that is still there |
| `waiting_for_host` | whose VM no host is suitable for: a hard affinity rule, full hosts, or no host up ([affinity.md](affinity.md#a-vm-no-host-is-suitable-for)) |

The `operation` of `failures_total`:

| `operation` | |
|---|---|
| `create` | The engine did not create the VM, or the group has no usable launch template version or vNIC profile |
| `launch` | The VM was created but did not get in service: not started, no IP address, not registered in a load balancer pool, abandoned by a launching hook, gone from oVirt |
| `delete` | The VM could not be deleted. It is tried again, and every attempt counts |
| `evaluate` | The evaluation of the group ended with an exception |

A launch that the group no longer needs and cancels, or that is removed through the API, is not a
failure.

`launch_duration_seconds` includes the launching hooks and the registration in the load
balancers, but not the copying of the disks if the engine finishes it before it answers. An
instance that returns from standby does not count.

With auto rollback, a failed refresh counts once as `Failed` and once more with the end of the
rollback.

### Scaling policies

Only for groups in the `metrics` mode. Labels: `group`, `policy` (id), `metric` (`cpu`, `ram`),
`operator`.

| Metric | Type | |
|---|---|---|
| `policy_value` | gauge | The value at the last evaluation, in percent; absent without data |
| `policy_threshold` | gauge | The threshold |
| `policy_triggered` | gauge | 1 when the value is past the threshold. Cooldowns and limits may still hold the scaling back |
| `policy_has_data` | gauge | 0 when the metrics source had no data. The group is not scaled in then |

The policies are not evaluated while the group waits for instances to be created or drained;
the gauges keep the last values in the meantime.

### Several services, restarts

- Only the leader exports the gauges of groups and policies. A service on standby has `leader`
  0 and none of them, so with several services every group still appears once.
- Counters and histograms live in the process: they start at 0 with every start and on every
  new leader. `rate()` and `increase()` handle that; do not read the plain values.
- The series of a deleted group disappear with it.

## Alerts

[monitoring/alerts.yml](monitoring/alerts.yml) has rules to start from. Copy the file to the
rules directory of Prometheus and adjust the times to your VMs.

| Alert | Severity | Means | Look at |
|---|---|---|---|
| `OvirtAutoscalerDown` | critical | The service does not answer or its main loop has stopped | `systemctl status ovirt-autoscaling`, its log |
| `OvirtAutoscalerNoLeader` | critical | No service holds the lease: nothing is scaled | The database and the connection to it |
| `OvirtAutoscalerRequestErrors` | warning | The engine, the provider or the metrics source keeps failing | `request_errors_total` by `service` and `reason` |
| `OvirtAutoscalerNotificationsFailed` | warning | A notification target lost messages; hooks end with their default result | The target, `POST /v2/notification-targets/{id}/test` |
| `OvirtAutoscalerGroupNotEvaluated` | critical | A group is not looked after for 10 minutes | The log lines with the name of the group |
| `OvirtAutoscalerEvaluationFailures` | warning | The evaluation of a group keeps raising | The exception in the log |
| `OvirtAutoscalerLaunchStuck` | warning | A VM has been launching for more than 30 minutes | The VM and its tasks in the engine, an open launching hook |
| `OvirtAutoscalerWaitingForHost` | warning | For 15 minutes no host has been suitable for a VM: a hard affinity rule, full hosts, or no host up | `placement_reason` of the instances, the hosts of the cluster |
| `OvirtAutoscalerLaunchFailures` | warning | VMs are not created or do not get in service | The activities of the group, the oVirt events |
| `OvirtAutoscalerDeleteFailures` | warning | A VM cannot be deleted | The event of the VM |
| `OvirtAutoscalerGroupBelowDesired` | warning | Fewer instances in service than desired for 30 minutes | The two alerts on launches |
| `OvirtAutoscalerGroupAtLimit` | warning | A policy asks for more, but the limit is reached | `max_size`, the cluster profile |
| `OvirtAutoscalerPolicyNoData` | warning | A policy has had no data for 15 minutes | The exporters, the DWH, the names of the VMs |
| `OvirtAutoscalerRefreshFailed` | warning | An instance refresh or its rollback failed | `status_reason` of the refresh |

A launch that hangs in the engine raises no request error, because the engine still answers. Only
`OvirtAutoscalerLaunchStuck` and `OvirtAutoscalerGroupBelowDesired` show it.

## Useful queries

```promql
# 95th percentile of the launch time by group, last day
histogram_quantile(0.95, sum by (group, le) (rate(ovirt_autoscaler_launch_duration_seconds_bucket[1d])))

# Room left before the limit
ovirt_autoscaler_group_capacity_limit - ovirt_autoscaler_group_desired_capacity

# How close each policy is to its threshold, 1 = reached
ovirt_autoscaler_policy_value / ovirt_autoscaler_policy_threshold

# VMs launched and deleted per hour
sum by (group, action) (increase(ovirt_autoscaler_actions_total{action=~"instance_.*"}[1h]))

# Mean response time of the engine
rate(ovirt_autoscaler_request_duration_seconds_sum{service="engine"}[5m])
  / rate(ovirt_autoscaler_request_duration_seconds_count{service="engine"}[5m])
```
