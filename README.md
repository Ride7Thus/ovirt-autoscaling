# oVirt autoscaling

Auto scaling groups of oVirt VMs, after AWS EC2 Auto Scaling: a FastAPI service with a
background controller that keeps every group at the capacity it needs.

- **API v2** (`ovirt_autoscaling/api`): groups, scaling policies, cluster profiles, instances,
  for users with an SSO token of the engine. Used by the oVirt WebAdmin plugin
  (`ovirt-autoscaling-gui`).
- **Controller** (`ovirt_autoscaling/controller`): every `[CONTROLLER] interval` seconds it
  reconciles every group (only one controller per database is active, see *Leader lease*).

- **Lifecycle** ([docs/lifecycle.md](docs/lifecycle.md)): lifecycle hooks, notifications to
  webhooks, SNS, SQS and AMQP, the termination notice before a VM is removed, scale-in
  protection, detaching, the activity journal of a group.
- **Load balancing** ([docs/load-balancing.md](docs/load-balancing.md)): the instances are
  members of load balancer pools of ovirt-provider-ovn (Octavia API) and leave them with a
  deregistration delay; health checks, replacement of unhealthy instances by an instance
  maintenance policy, standby.
- **Instance refresh** ([docs/instance-refresh.md](docs/instance-refresh.md)): the instances
  are replaced in batches by a new launch template version, with warmup, checkpoints, cancel
  and rollback; the maximum instance lifetime replaces old instances.
- **Metadata** ([docs/metadata.md](docs/metadata.md)): the VMs read their lifecycle state, the
  termination warning, the rebalance recommendation and their tags as with the AWS instance
  metadata service, through ovirt-ovn-metadata-agent on the hypervisors
  (`ovirt-ovn-metadata-agent-autoscaling`) or the API; a lifecycle helper in the VM runs
  scripts on these events and completes lifecycle hooks.

## How a group is scaled

`desired_capacity` is the single target; the controller makes the number of *serving*
instances match it. Who changes it depends on the `scaling_mode` of the group:

| `scaling_mode` | `desired_capacity` is changed by |
|---|---|
| `metrics` (default) | the scaling rules and the API |
| `manual` | the API only (`set-desired-capacity`, e.g. from a scaler of your own); the rules of the group are kept but not evaluated |

Each cycle, per group:

1. `desired_capacity` is clamped to `[min_size, max_size]` and to what the cluster
   profile (`cpu_max` vCPUs, `ram_max` GiB) can hold.
2. If serving instances are missing while some are draining, the drain is cancelled
   first instead of creating new VMs (never for instances removed via API, see
   *Removing a specific instance*).
3. Drained instances are deleted (in the background).
4. Serving instances are created or drained until they match `desired_capacity`.
   In the `metrics` mode a gap caused only by failed instances lowers `desired_capacity`
   instead of retrying forever (at `min_size` a replacement is created; the rules raise it
   again when the load needs it). In the `manual` mode `desired_capacity` is never lowered:
   failed instances are replaced.
5. Scaling rules, `metrics` mode only (decision logic: `ovirt_autoscaling/controller/policy.py`):
   - `>` / `>=` rules scale up by `adjustment_value` when the metric is above the
     threshold; with several triggered rules the largest adjustment wins. A scale-up is
     postponed by the rate limit and when instances still starting are expected to absorb
     the load (unless the load is above `threshold * critical-threshold-multiplier`).
   - `<` / `<=` rules scale down by `adjustment_value` (hard scale-down).
   - A `>` rule whose metric is below `threshold / soft-scale-down-divisor` removes one
     instance (soft scale-down, if `soft_scale_down_enabled`).
   - Scale-up always wins. A rule that could not be evaluated (metrics source unreachable,
     no samples, no mature instances, ...) blocks any scale-down: missing data is never read
     as 0% load.
   - Scale-down waits for the cooldown (`evaluation_period * scale-down-cooldown-factor`
     after the last scale action and after the last instance put in service) and for
     instances still starting.

### Metrics

The `cpu` and `ram` rules read the average load of the group's instances over the last
`evaluation_period` minutes from the source in `[METRICS] source`; an instance counts once it
has been in service for the whole period (+ `metrics-maturity-buffer-minutes`). `cpu_requests`
and `ram_requests` come from Kubernetes (see below) whatever the source.

| Source | Where from | Notes |
|---|---|---|
| `prometheus` (default) | libvirt exporter metrics in `[PROMETHEUS] url`, VMs matched by name | |
| `dwh` | `ovirt_engine_history.vm_samples_history` (`cpu_usage_percent`, `memory_usage_percent`, as WebAdmin shows them), VMs matched by id; per VM averaged, then over the VMs | DWH stores a sample about once a minute: `evaluation_period` is at least 2 (the API refuses less, older rules are read over 2 minutes). Needs ovirt-engine-dwh installed and running |

`ovirt-autoscaling-setup metrics --dwh` reads the DWH database address that engine-setup wrote
for the engine (`/etc/ovirt-engine/engine.conf.d/10-setup-dwh-database.conf`), tries a query
and writes `[METRICS]` and `[DWH]` to `conf.d/20-metrics.conf` (mode 0640); `--dwh-url` takes
another address. `metrics --prometheus URL` switches back. Restart the service afterwards.

The same source ranks the instances by their load over the last 3 minutes when the group
shrinks; an instance without data counts as fully loaded.

### Removing instances

Removing an instance takes several cycles. The candidate (never one protected from scale in;
an instance of an older launch template version first, then the lowest load) gets the
termination notice of the group (`termination_notice_seconds`, default 120): it no longer
counts, but the VM works until `termination_time`, and the removal is cancelled if the group
needs the capacity again meanwhile. Then its load balancer members take no new connections for
the deregistration delay of their pools, the terminating lifecycle hooks run, a Kubernetes node
is cordoned and its pods are evicted (see below), the VM is deleted, and last its members. See
[docs/lifecycle.md](docs/lifecycle.md) and [docs/load-balancing.md](docs/load-balancing.md).

### New instances

A new instance gets its DB id first, and the VM is created as
`<naming_template>-<last 6 chars of the id>` from the launch template version of the group
(see *Launch templates*). Its disks are clones of the template disks in their format and
allocation (thin stays thin, preallocated stays preallocated), so the VM does not depend on the
template. The instance records the version it was created with.

The engine copies the initialization of the template (cloud-init, ignition or sysprep) into
the new VM, host name included. The VM gets the template's initialization with the version's
laid over it, and its own name as host name; the SSH host keys are regenerated unless the
version says otherwise. A template without initialization gets none, unless the version has one.

Before the first start the VM gets what needs it to exist: the vNIC profiles, the affinity
groups and labels, the initialization again when `custom_script` uses `{{ vm_id }}`, and the boot
disk grown to `disk_size_gb`. Then the VM is started; once the guest agent reports an IP
address the launching lifecycle hooks run; once they are completed (at once without hooks) the
instance becomes a member of the load balancer pools of its group, then it is in service. Any
failure marks it `failed`; the watchdog removes failed
instances and the group gets a replacement. After a restart, instances that were still starting
are resumed with the version they were created with.

## Launch templates

What a VM is launched with lives in a launch template, as in EC2: a name and numbered versions
that never change (a change is a new version). A group names a launch template and the version
to launch: a number, `$Default` (the one the template marks as default) or `$Latest`. The
migration to launch templates gave every group a template of its own whose version 1 holds its
former `template_id`, `vm_cpu` and `vm_ram`.

| Field of a version | |
|---|---|
| `template_id`, `cluster_id` | the oVirt template; the template's cluster when not given |
| `cpu`, `memory_gb` | vCPUs (cores of one socket) and GiB instead of the template's; the memory is fully guaranteed (no ballooning) |
| `instance_type_id` | sizes the VM instead (not together with `cpu` / `memory_gb`) |
| `cpu_profile_id`, `custom_properties` | as in oVirt |
| `vnic_profiles` | `[{nic, vnic_profile_id}]`: the profile of a template NIC, or a NIC added |
| `disk_size_gb` | the boot disk is grown to it before the first start (never shrunk) |
| `placement` | `affinity` (`migratable`, `user_migratable`, `pinned`), `host_ids`, `affinity_group_ids`, `affinity_label_ids` |
| `initialization` | laid over the template's: `custom_script`, `user_name`, `authorized_ssh_keys`, `dns_servers`, `dns_search`, `timezone`, `regenerate_ssh_keys`, `nic_configurations` |
| `tags` | tags of the instances; a group tag with the same key wins |
| `lifecycle_helper` | `true` (default): cloud-init guests get the lifecycle helper with their metadata ([docs/metadata.md](docs/metadata.md#the-lifecycle-helper)) |

`custom_script` is what the OS of the template reads: cloud-config YAML for cloud-init, an
ignition config (JSON) for CoreOS-like OS types, a sysprep answer file (XML) for Windows. It may
use `{{ vm_name }}`, `{{ vm_id }}`, `{{ group }}`, `{{ tags.<key> }}`, `{{ instance_token }}`
and `{{ api_url }}` (see [docs/lifecycle.md](docs/lifecycle.md#instance-token)). A new version is
checked before it is stored: the engine objects it names exist, the script parses (with the
placeholders filled in), an ignition config does not write `/etc/hostname` (the engine writes
the VM name there), `disk_size_gb` is not below the template's boot disk. A static address in
`nic_configurations` is accepted with a warning: every VM of the version gets it. With sysprep
the VM name is the Windows computer name of at most 15 characters, so the groups of such a
version have a `naming_template` of at most 8. The cluster profile limit is computed with the
size of the version.

## Kubernetes node groups

A group with `kubernetes_node: true` holds Kubernetes nodes. Their cluster is the connection in
`kubernetes_cluster_id` (`/v2/kubernetes-clusters`, see *Several clusters* below), or, without
one, the cluster in `[KUBERNETES] api-url`. The VM has to join the cluster under its VM name (its
host name, see *New instances*), e.g. from the cloud-init of the template, so the Node name is the
VM name.

- **Rules.** `cpu_requests` and `ram_requests` are the share (%) of the allocatable CPU / memory
  of the group's Ready nodes that the pods on them request (finished pods excluded, DaemonSet
  pods included), read from the Kubernetes API. Every provisioned node counts right away, there
  is no maturity wait. A rule without data (API unreachable, no Ready node) blocks scale-down.
  `cpu` and `ram` (libvirt usage) still work for these groups.
- **Choosing a node to remove.** The node with the lowest requests goes first. Never removed:
  - nodes annotated `ovirt-autoscaling/scale-down-disabled: "true"`;
  - nodes holding a local volume: a Bound or Released PV whose node affinity names the node
    with a `*hostname` / `*nodename` key, e.g. the `openebs-lvm-vgssd` volume of a vCluster's etcd;
  - on a rule-driven scale-down, a node without which the requests of the remaining nodes would
    exceed the lowest threshold of the group's `>` request rules for that resource (100 % when
    there is none). A scale-down through `desired_capacity` skips this check.
- **Drain.** The node is cordoned and marked `terminating`. Every cycle its pods are evicted
  through the Eviction API, which respects PodDisruptionBudgets; DaemonSet and static pods stay.
  When no other pod is left, the VM is deleted, then the Node object as soon as it is no longer
  Ready (at most `[KUBERNETES] node-delete-timeout` seconds later). A drain blocked for longer
  than `[KUBERNETES] drain-warn-minutes` sends a warning to oVirt events. When the Kubernetes API is
  unreachable the node keeps draining; it is deleted without its pods being evicted only when
  its VM is down or gone. A cancelled drain uncordons the node.
- **A node that is not found** has no pods to evict, so its VM goes. But when **not one** node
  of the group is found in its cluster (the group points to a wrong cluster, or its VMs did not
  join), drains and scale-in wait and a warning goes to oVirt events: otherwise the VMs of
  another cluster's nodes would go without a drain. `DELETE /v2/instances/{vm_id}?force=true`
  and VMs that are down still go, and the deletion of a group does not drain.
- **Other removals** (group deletion, `DELETE /v2/instances/{vm_id}` without `drain`, failed instances)
  delete the VM right away and then the Node object, again once it is no longer Ready.
- **VM size.** `cpu` and `memory_gb` of the launch template version replace the template's size,
  so one template serves several node profiles.
- Pods that wait for room inside a vCluster stay in its own API and are not seen by the host
  cluster, so growth follows the request share only.

The token needs these rights in the cluster. The Kyverno policy `ovirt-autoscaling-node-scope`
(kub/resources) narrows the writes to nodes with the label `ovirt-autoscaling/group`, which the
kubelet sets at join: only `spec.unschedulable` may change, and a node may be deleted only when it
is not Ready.

```yaml
rules:
  - apiGroups: [""]
    resources: [nodes]
    verbs: [get, patch, delete]
  - apiGroups: [""]
    resources: [pods, persistentvolumes]
    verbs: [list]
  - apiGroups: [""]
    resources: [pods/eviction]
    verbs: [create]
  - apiGroups: [""]
    resources: [namespaces]
    resourceNames: [kube-system]
    verbs: [get]
```

The UID of the namespace `kube-system` tells one cluster from another (see *Several clusters*);
without the right to read it the check is skipped with a warning. The checks of a connection
read the rights of the token with `SelfSubjectAccessReview`, which Kubernetes allows every
authenticated user by default.

Example: a vCluster node group of 8 vCPU / 16 GiB nodes that grows above 80 % requests and
shrinks below 40 %. First the launch template (`POST /v2/launch-templates`), then the group
(with `"kubernetes_cluster_id": "<connection>"` for a cluster of `/v2/kubernetes-clusters`):

```json
{"name": "vcluster-node", "version": {"template_id": "<template>", "cpu": 8, "memory_gb": 16}}
```

```json
{"name": "vcluster-demo", "naming_template": "vcluster-demo", "launch_template_id": "<launch template>",
 "cluster_configuration_profile_id": "<profile>", "min_size": 1, "max_size": 4, "desired_capacity": 1,
 "soft_scale_down_enabled": false, "kubernetes_node": true}
```

Rules: `cpu_requests > 80` and `ram_requests > 80` (`adjustment_value` 1), `cpu_requests < 40`
and `ram_requests < 40`, `evaluation_period` 3.

### Several clusters

A connection to a cluster, `POST /v2/kubernetes-clusters`:

```json
{"name": "ovks-prod", "api_url": "https://203.0.113.10:6443", "ca_data": "LS0tLS1C…", "token": "eyJ…"}
```

- `api_url` is `https://host[:port]` without a path; `ca_data` the base64 of the PEM CA
  certificates (`certificate-authority-data` of a kubeconfig), `null` for the CAs of the system.
- The token is stored encrypted (*Secrets in the database*) and never returned: the answers
  have `token_set` and `token_expires_at` (`exp` of the JWT; `null` for a token without one).
  `PATCH` without `token` keeps it, `"token": ""` removes it.
- Neither the connection nor a group on it needs the cluster to be reachable: they can be made
  before the cluster exists, and the VMs are launched without the Kubernetes API.
- A group points to it with `kubernetes_cluster_id` (`kubernetes_node: true` is needed). `PATCH`
  of a group with `kubernetes_cluster_id: null` returns it to `[KUBERNETES]`. A group with
  instances moves to another cluster only when every node of its instances is found there, no
  instance is launched or terminated and no instance refresh runs (409 otherwise): this moves a
  group from `[KUBERNETES]` to a connection without new VMs.
- `DELETE` of a connection answers 409 while a group, one being deleted too, uses it.

| `status` | |
|---|---|
| `Pending` | no token: no request goes to the cluster, drains and scale-in wait |
| `Ready` | the API answers, the token is accepted and has the rights (also before the first check) |
| `Unreachable` | no connection, timeout, TLS error, 5xx |
| `Unauthorized` | 401 |
| `Forbidden` | the token lacks rights, listed in `status_reason` |
| `Mismatch` | another cluster answers at the address: the UID of `kube-system` is not the one remembered at the first connection. No request goes to the cluster |

Only `Pending` and `Mismatch` stop the requests; with the others every request is still tried,
so the service goes on as soon as the API is back. Each client checks the UID of `kube-system`
before its first request, and again before a cordon, an eviction or a deletion once its last check
is `check-interval` old; it never follows redirects, so the token goes only to the address given.
A new `api_url`, `ca_data` or token (`revision` + 1) is used from the next request without a
restart; the requests under way end with the previous one. The UID of a connection does not change:
another cluster needs a new connection.

The active controller checks every connection with a token each `[KUBERNETES] check-interval`
seconds: `/version`, the UID, the rights of the token. Changes of the state go to the log and to
oVirt events, as does a token that expires within 7 days; `POST /v2/kubernetes-clusters/{id}/test`
checks now and answers with the result. `ovirt_autoscaler_kubernetes_cluster_up{cluster}` is 1
while a connection is `Ready`.

## Configuration

The service reads, each overriding the previous one:

1. the defaults below;
2. `/run/ovirt-autoscaling/auto.conf`: values found on the engine host at service start;
3. `/etc/ovirt-autoscaling/ovirt-autoscaling.conf`;
4. `/etc/ovirt-autoscaling/conf.d/*.conf`, in name order;
5. environment variables `OVIRT_AUTOSCALING__<SECTION>__<KEY>` (`-` in a key is written as `_`),
   e.g. `OVIRT_AUTOSCALING__DATABASE__URL`, for containers.

`OVIRT_AUTOSCALING_CONF_DIR` and `OVIRT_AUTOSCALING_RUN_DIR` move the two directories.
Unknown options are logged and ignored.

```ini
[DATABASE]
url = postgresql://ovirt_autoscaling:secret@localhost/engine
schema = ovirt_autoscaling

[OVIRT]
url = https://engine.example.com/ovirt-engine/api
username = autoscaling@internal
password = secret
ca-file = /etc/pki/ovirt-engine/ca.pem

[PROMETHEUS]
url = http://prometheus.example.com:9090
```

| Section | Key | Default | Description |
|---|---|---|---|
| `DATABASE` | `url` | `postgresql+asyncpg://postgres:postgres@localhost:5432/postgres` | `postgresql://`, `mariadb://`, `mysql://` or `sqlite:///<path>`; the async driver is chosen automatically. Written by `db setup` |
| `DATABASE` | `schema` | — | PostgreSQL only: schema of the tables (`ovirt_autoscaling` in the engine database) |
| `DATABASE` | `secret-key-file` | `/etc/ovirt-autoscaling/secret.key` | keys of the secrets stored in the database, see *Secrets in the database* |
| `API` | `host` / `port` | `127.0.0.1` / `8098` | API listen address (behind the engine's Apache) |
| `API` | `root-path` | — | Path prefix of the proxy, for the links of `/docs`; `auto.conf` sets `/ovirt-autoscaling-api` |
| `API` | `public-url` | `https://<host of [OVIRT] url>/ovirt-autoscaling-api` | The API as VMs and notification receivers reach it: `CompleteUrl` of lifecycle actions, `{{ api_url }}` |
| `API` | `reload` | `false` | uvicorn auto-reload (development only) |
| `LOGGING` | `level` | `INFO` | |
| `AUTH` | `auth-plugin` | `role` | Who may use the API: `role`, `group` or `username` (see *Authentication*) |
| `AUTH` | `sso-client-id` / `sso-client-secret` | `ovirt-autoscaling` / — | SSO client of the service; written by `setup sso` |
| `AUTH` | `admin-role-id` / `admin-role-scope` | SuperUser (`00000000-0000-0000-0000-000000000001`) / `system` | `role`: the role, and where it has to be assigned (`system` or `any`) |
| `AUTH` | `admin-group-attribute-name` / `admin-group-attribute-value` | `AAA_AUTHZ_GROUP_NAME;java.lang.String;0eebe54f-…` / — | `group`: the group attribute and its value (required) |
| `AUTH` | `admin-user-name` | `admin@internal` | `username`: the one user allowed |
| `AUTH` | `metadata-reader-role-id` | ReadOnlyAdmin (`def0000c-0000-0000-0000-def00000000c`) | Who may read the metadata of every instance: the engine account of ovirt-ovn-metadata-agent on the hypervisors (see [docs/metadata.md](docs/metadata.md#who-may-read-the-metadata)); empty: nobody but users and the instances |
| `AUTH` | `token-cache-seconds` / `timeout` | `60` / `30` | How long a successful token check is remembered / seconds per SSO or engine API request |
| `OVIRT` | `url`, `username`, `password`, `ca-file` | — | oVirt engine API (required); its host also serves the SSO the tokens are checked with |
| `OVIRT` | `vm-ready-timeout` / `vm-ready-interval` | `1800` / `5` | Waiting for a new VM to leave `image_locked` (cloning disks takes time) |
| `OVIRT` | `vm-ip-timeout` | `600` | Waiting for the VM IP (guest agent) |
| `OVIRT` | `shutdown-retries` / `shutdown-timeout` | `3` / `60` | Graceful shutdown attempts / seconds each, then force stop |
| `OVIRT` | `connections` | `4` | Parallel oVirt API connections (one per worker thread) |
| `OVIRT` | `request-timeout` | `120` | Seconds per oVirt API request |
| `METRICS` | `source` | `prometheus` | Where `cpu` / `ram` come from: `prometheus` or `dwh` (see *Metrics*) |
| `PROMETHEUS` | `url` | `http://localhost:9090` | Prometheus with libvirt exporter metrics |
| `PROMETHEUS` | `timeout` | `10` | Seconds per query |
| `DWH` | `url` | — | PostgreSQL URL of the DWH database `ovirt_engine_history`; written by `setup metrics --dwh` |
| `DWH` | `timeout` | `10` | Seconds per query and per connection attempt |
| `KUBERNETES` | `api-url`, `token` | — | Kubernetes API and ServiceAccount token for `kubernetes_node` groups without `kubernetes_cluster_id` |
| `KUBERNETES` | `ca-data` | — | Base64 PEM of the cluster CA, as `certificate-authority-data` in a kubeconfig; the system CAs without it |
| `KUBERNETES` | `timeout` | `10` | Seconds per Kubernetes API request (every cluster, as the three options below) |
| `KUBERNETES` | `check-interval` | `60` | Seconds between the checks of the connections of `/v2/kubernetes-clusters` |
| `KUBERNETES` | `drain-warn-minutes` | `30` | Warn when a node drain takes longer |
| `KUBERNETES` | `node-delete-timeout` / `node-delete-interval` | `300` / `10` | After the VM is deleted, how long / how often to wait for its node to leave Ready before deleting the Node object |
| `CONTROLLER` | `interval` | `30` | Seconds between controller cycles |
| `CONTROLLER` | `vm-start-retries` / `vm-start-delay` | `30` / `15` | VM start attempts / seconds between them |
| `CONTROLLER` | `scale-down-cooldown-factor` | `3` | Scale-down cooldown = `evaluation_period` × factor |
| `CONTROLLER` | `soft-scale-down-divisor` | `10` | Soft scale-down below `threshold / divisor` |
| `CONTROLLER` | `critical-threshold-multiplier` | `1.5` | Scale up despite starting instances above `threshold × multiplier` |
| `CONTROLLER` | `scale-up-rate-limit-count` / `scale-up-rate-limit-window` | `2` / `12` | Max instances created per window (minutes) |
| `CONTROLLER` | `metrics-maturity-buffer-minutes` | `1` | An instance is measured after `evaluation_period` + buffer since it is in service |
| `CONTROLLER` | `failed-instance-cleanup-minutes` | `10` | Failed instances older than this are deleted |
| `CONTROLLER` | `provision-hard-timeout-minutes` | `120` | Instances not in service after this long are deleted |
| `CONTROLLER` | `watchdog-interval` / `orphan-cleanup-interval` | `60` / `300` | Seconds between failed-instance / orphaned-row cleanups |
| `CONTROLLER` | `notification-throttle-seconds` | `3600` | Repeated warnings (limit reached, ...) go to oVirt events at most this often |
| `CONTROLLER` | `leader-lease-ttl` | `0` | Seconds the leader lease lasts without renewal; `0`: 3 × `interval` |
| `CONTROLLER` | `thread-pool-size` | `32` | Threads for other synchronous calls (DNS resolution, ...) |
| `CONTROLLER` | `activity-retention-days` | `42` | Activities of the groups older than this are deleted |
| `CONTROLLER` | `health-check-interval` | `30` | Seconds between the health checks of a group (see [docs/load-balancing.md](docs/load-balancing.md#health-checks)) |
| `LOAD_BALANCING` | `keystone-url` | `https://<host of [OVIRT] url>:35357/v2.0` | Keystone of ovirt-provider-ovn; its catalog names the Octavia and networking endpoints |
| `LOAD_BALANCING` | `username` / `password` | `[OVIRT] username` / `password` | The engine user the provider is asked as |
| `LOAD_BALANCING` | `ca-file` | `[OVIRT] ca-file` | CA of the provider's certificate |
| `LOAD_BALANCING` | `timeout` | `30` | Seconds per provider request |
| `LOAD_BALANCING` | `register-timeout` | `300` | A new instance not registered in its pools within this time fails |
| `NOTIFICATIONS` | `timeout` / `retries` | `10` / `5` | Seconds per delivery attempt / further attempts after a failed one (see [docs/lifecycle.md](docs/lifecycle.md#delivery)) |

## Running

The service runs on the engine host. The API is on `https://<engine>/ovirt-autoscaling-api/`,
where the engine's Apache passes it on to `127.0.0.1:8098`.

### Packages

| Package | What |
|---|---|
| `ovirt-autoscaling-common` | `/etc/ovirt-autoscaling`, `ovirt-autoscaling-setup`, the unit `ovirt-autoscaling-prepare`, the Apache configuration of `/ovirt-autoscaling-api/`, the user `ovirt-autoscaling` |
| `ovirt-autoscaling` | the service from a venv of python3.12 in `/usr/libexec/ovirt-autoscaling/venv` |
| `ovirt-autoscaling-podman` | the service image run by a quadlet unit (podman >= 4.4) |
| `ovirt-autoscaling-docker` | the service image run by a systemd unit with `docker run` |
| `ovirt-autoscaling-image` | the image for hosts without registry access: loaded into podman or docker on installation |
| `ovirt-ovn-metadata-agent-autoscaling` | for the hypervisors, next to ovirt-ovn-metadata-agent: the metadata of the instances for their VMs ([docs/metadata.md](docs/metadata.md#on-the-hypervisors-ovirt-ovn-metadata-agent-autoscaling)) |

The unit is `ovirt-autoscaling` with all three of `ovirt-autoscaling`, `-podman` and `-docker`.
They conflict with each other, and `dnf swap ovirt-autoscaling ovirt-autoscaling-podman` moves
from one to another; the configuration stays with `-common`. A running service is started
again after the swap. `ovirt-autoscaling-image` needs `-podman` or `-docker`: remove it before
a swap to `ovirt-autoscaling`.

```bash
dnf install ovirt-autoscaling                 # or ovirt-autoscaling-podman ovirt-autoscaling-image
ovirt-autoscaling-setup db setup --engine     # or --url ...: see Database
ovirt-autoscaling-setup sso                   # see Authentication
ovirt-autoscaling-setup metrics --dwh         # or --prometheus URL: see Metrics
# [OVIRT] username and password in /etc/ovirt-autoscaling/conf.d/40-ovirt.conf (mode 0640, group ovirt-autoscaling)
systemctl restart ovirt-autoscaling
curl --cacert /etc/pki/ovirt-engine/ca.pem https://$(hostname -f)/ovirt-autoscaling-api/healthz
```

- `ovirt-autoscaling-prepare` runs before every start of the service and writes
  `/run/ovirt-autoscaling/auto.conf`: `[OVIRT] url` from `ENGINE_FQDN` of
  `/etc/ovirt-engine/engine.conf.d`, `ca-file` (a copy of the engine CA) and `[API] root-path`.
  Everything else comes from the files `ovirt-autoscaling-setup` writes to `conf.d`.
- With `-podman` and `-docker` the container gets `/etc/ovirt-autoscaling` of the host as a
  volume, so the key of the secrets (*Secrets in the database*) stays on the host. The image run
  some other way needs a volume for it too: mount a directory at `/etc/ovirt-autoscaling` (or
  point `OVIRT_AUTOSCALING__DATABASE__SECRET_KEY_FILE` to a file on a volume) and create the key
  there once with `ovirt-autoscaling-setup secrets key`. A key inside the container is gone with
  the container, and so are the secrets stored with it.
- The containers use the host network and the service user of the host. They mount
  `/etc/ovirt-autoscaling`, `/run/ovirt-autoscaling` and `/var/lib/ovirt-autoscaling` (for a
  SQLite database) at the same paths. The image is never pulled: build it (`make image`),
  load it (`ovirt-autoscaling-image`) or pull and tag it with the name of the unit. Another
  image goes to `IMAGE=` in `/etc/ovirt-autoscaling/container.env` (docker, setup) and `Image=`
  in a drop-in `/etc/containers/systemd/ovirt-autoscaling.container.d/*.conf` (podman).
- With `-podman`/`-docker`, `ovirt-autoscaling-setup` runs in the image as root with the root
  of the host at `/host`: it reads the engine configuration there and runs psql and
  `ovirt-register-sso-client-tool` on the host through chroot.
- Logs are in the journal: `journalctl -u ovirt-autoscaling`.

From a checkout:

```bash
pip install .
ovirt-autoscaling-setup db setup --engine
ovirt-autoscaling-setup sso
ovirt-autoscaling                           # API and controller
```

### Building

All builds run in containers; the host needs podman or docker and make.

```bash
make check                                   # ruff, the contract, tests on SQLite
make image                                   # ovirt-autoscaling:<version>
make image-tar rpm PLATFORM=linux/amd64      # dist/rpmbuild/RPMS: the RPMs for x86_64, -image included
```

The RPMs are built on CentOS Stream 9: `ovirt-autoscaling` (arch) gets a venv built from the
wheels of `requirements.txt`, and the rest are noarch. CI (`.github/workflows/ci.yml`) runs the
tests on PostgreSQL, MariaDB and SQLite and builds the RPMs and the image; for a tag it
creates the GitHub release with the RPMs (x86_64, el9) and `SHA256SUMS`.

Releases: [GitHub releases](https://github.com/Ride7Thus/ovirt-autoscaling/releases), rules in
[Maintainers.md](Maintainers.md). `.github/workflows/image.yml` publishes the image to
`ghcr.io/ride7thus/ovirt-autoscaling` (linux/amd64 and linux/arm64):

| Tag | Image |
|---|---|
| `<version>`, for example `2.0.0` | the release `<version>` |
| `<major>.<minor>`, for example `2.0` | the latest release of that line |
| `latest` | the latest release |
| `master`, `sha-<commit>` | the current `master`, not a release |

The units use the local name `ovirt-autoscaling:<version>`: `podman pull
ghcr.io/ride7thus/ovirt-autoscaling:<version>` and `podman tag` it with that name (docker: the
same).

### Database

PostgreSQL, MariaDB/MySQL and SQLite are supported. `ovirt-autoscaling-setup db setup` chooses
the database, writes `[DATABASE]` to `/etc/ovirt-autoscaling/conf.d/10-database.conf` (mode
0640, it holds the password) and applies the migrations.

- `db setup --engine`: the tables go to the schema `ovirt_autoscaling` of the engine database,
  owned by the role `ovirt_autoscaling`, which has no rights on the engine tables. The address
  comes from `/etc/ovirt-engine/engine.conf.d/10-setup-database.conf`. A local engine database
  is prepared through psql as `postgres`: role, schema, and `pg_hba.conf` lines like the ones
  engine-setup writes for the engine user. For a remote one the SQL is printed for its
  administrator (`--print-sql` only prints it); then run `db upgrade`. A re-run keeps the password.
  The engine user becomes a member of the role: `engine-backup` dumps the whole engine database
  as that user, the schema included, and its restore sets the owners back. After a restore
  without owners (`engine-backup --provision-db`), run `db setup --engine` again: it gives the
  schema and its tables back to the role.
- `db setup --url URL [--schema NAME]`: a database of its own, e.g.
  `mariadb://autoscaling:secret@db.example.com/ovirt_autoscaling` or
  `sqlite:////var/lib/ovirt-autoscaling/autoscaling.db` (one host only).
- `db upgrade`: applies new migrations (after a package update).

The migrations are part of the package (`ovirt_autoscaling/db/alembic`); 2.0 starts with one
that squashes those of 1.x. A 1.x database is not upgraded in place (`db upgrade` refuses it):
set up a new database and copy the data with `db import --from <URL of the 1.x database>`
(`--dry-run` checks only). Profiles, groups, rules, instances and cooldowns keep their ids;
every group gets a launch template whose version 1 holds its `template_id`, `vm_cpu` and
`vm_ram`; `ansible_role` is dropped. The target has to be empty; stop the 1.x service first,
the groups own its VMs.

### Secrets in the database

The secrets the API takes (the `secret` of notification targets, the `token` of Kubernetes
clusters) are stored encrypted with a
key of the service host, so the database and its backups (`engine-backup`) do not hold them in
the clear. The API never returns them.

- The key file is `/etc/ovirt-autoscaling/secret.key` (`[DATABASE] secret-key-file`), mode 0640,
  group `ovirt-autoscaling`: Fernet keys (AES-128-CBC with HMAC-SHA256), one per line.
  `ovirt-autoscaling-prepare` creates it at the first start; `ovirt-autoscaling-setup secrets
  key` creates it where prepare does not run. **Keep a copy with the backups of the database**,
  and give every instance of the service on one database the same file: without it the stored
  secrets cannot be read and have to be given again.
- Without a key, an API call that gives a secret answers 503, and a delivery that needs one
  fails.
- Secrets 2.0 stored in the clear are encrypted at every start of the service and by
  `ovirt-autoscaling-setup db upgrade`; a value in the clear is still read until then.
- Rotation: put a new key on the first line, keep the old one below it, run
  `ovirt-autoscaling-setup secrets encrypt --rotate` (every secret is encrypted again with the
  new key), copy the file to the other hosts, then remove the old line.

### Leader lease

Only one controller per database acts on VMs: the holder of the `controller` row of
`controller_lease`. It renews the lease every cycle; the lease expires `leader-lease-ttl`
seconds (3 cycles) after the last renewal, on the database clock, so the clocks of the hosts
do not matter. A second instance against the same database (a redeploy overlap, a local run)
stays on standby and takes over once the lease expires, or right away when the leader stops
cleanly. The API is served by every instance. A leader that cannot renew keeps acting while its
own lease surely lasts; once it is lost or taken over, it cancels its work in progress and the
new leader resumes it.

### Health and metrics

- `GET /healthz`: 200 while the controller loop is alive, 503 otherwise
- `GET /metrics`: Prometheus metrics (`ovirt_autoscaler_up`, `ovirt_autoscaler_leader`,
  `ovirt_autoscaler_group_desired_capacity`, `ovirt_autoscaler_group_instances{state}`,
  `ovirt_autoscaler_actions_total`, `ovirt_autoscaler_kubernetes_cluster_up{cluster}`, ...)

## API v2

The contract is [docs/openapi/autoscaling-v2.yaml](docs/openapi/autoscaling-v2.yaml) (generated
from the code, the GUI is built against it); the service also serves it at `/docs` and
`/openapi.json`.

| Path | Methods |
|---|---|
| `/v2/tokens` | `POST` user name and password → SSO token (no token needed) |
| `/v2/info` | `GET` version, metrics source, minimum `evaluation_period`, controller state |
| `/v2/groups`, `/v2/groups/{id}` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (202: the controller deletes the VMs, then the group) |
| `/v2/groups/{id}/set-desired-capacity` | `POST`, see below |
| `/v2/groups/{id}/instances` | `GET` |
| `/v2/groups/{id}/policies`, `/v2/policies/{id}` | scaling policies (the rules of the `metrics` mode): `GET`, `POST`; `GET`, `PATCH`, `DELETE` |
| `/v2/cluster-profiles`, `/v2/cluster-profiles/{id}` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (409 while a group uses it) |
| `/v2/launch-templates`, `/v2/launch-templates/{id}` | `GET`, `POST` (with version 1); `GET`, `PATCH` (`name`, `description`, `default_version`), `DELETE` (409 while a group uses it) |
| `/v2/launch-templates/{id}/versions`, `.../versions/{version}` | `GET` (newest first), `POST` (`source_version` + the fields that change); `GET` (number, `$Default`, `$Latest`), `DELETE` (409 for the default and the latest version and for one a group or an instance uses) |
| `/v2/instances?autoscaling_group_id=`, `/v2/instances/{vm_id}` | `GET`; `GET`, `DELETE`, see below |
| `/v2/instances/{vm_id}/set-protection`, `.../detach` | `POST`: scale-in protection; take the instance out of its group, the VM keeps running |
| `/v2/instances/{vm_id}/set-health`, `.../enter-standby`, `.../exit-standby` | `POST`: mark it unhealthy (it is replaced) or healthy again; standby and back |
| `/v2/groups/{id}/load-balancers`, `/v2/load-balancer-attachments/{id}`, `.../members` | `GET`, `POST` (pool, port, subnet); `PATCH` (`deregistration_delay`), `DELETE` (202: the members drain, then go); `GET` |
| `/v2/instances/{vm_id}/lifecycle-actions`, `.../complete-lifecycle-action` | `GET`; `POST` (also with the instance token of the VM) |
| `/v2/instances/{vm_id}/metadata` | `GET` the metadata of the instance, for the instance (its instance token), the hypervisors (`[AUTH] metadata-reader-role-id`) and users ([docs/metadata.md](docs/metadata.md)) |
| `/v2/groups/{id}/lifecycle-hooks`, `/v2/lifecycle-hooks/{id}` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` |
| `/v2/lifecycle-actions/{token}/complete`, `.../heartbeat` | `POST`, with the token of the action instead of an SSO token |
| `/v2/notification-targets`, `/v2/notification-targets/{id}`, `.../test` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (409 while used); `POST` |
| `/v2/groups/{id}/notifications`, `.../notifications/{target_id}` | `GET`; `PUT`, `DELETE` |
| `/v2/kubernetes-clusters`, `/v2/kubernetes-clusters/{id}`, `.../test` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (409 while a group uses it); `POST`, see *Several clusters* |
| `/v2/groups/{id}/activities?limit=` | `GET`, newest first |
| `/v2/groups/{id}/instance-refreshes`, `/v2/instance-refreshes/{id}`, `.../cancel`, `.../rollback` | `GET` (newest first), `POST` (201; 409 while one is active); `GET`; `POST`; `POST` |

Lifecycle hooks, notifications and activities: [docs/lifecycle.md](docs/lifecycle.md). Load
balancers, health, replacement and standby: [docs/load-balancing.md](docs/load-balancing.md).
Instance refresh and maximum instance lifetime: [docs/instance-refresh.md](docs/instance-refresh.md).
Metadata of the instances: [docs/metadata.md](docs/metadata.md).

- Ids in paths are UUIDs; anything else returns 422. `{vm_id}` is the oVirt VM id.
- Policies: `metric_name` is `cpu`, `ram`, `cpu_requests` or `ram_requests`, `comparison_operator` one of `>`, `>=`, `<`, `<=`,
  `evaluation_period` and `adjustment_value` > 0, `threshold` in (0, 100].
- Groups: `min_size <= max_size`, sizes >= 0; `desired_capacity` is clamped by the controller.
  `scaling_mode` is `metrics` or `manual`. `tags` is a map of strings (keys up to 128
  characters, values up to 256). `launch_template_version` is a number, `$Default` (when not
  given) or `$Latest`, and has to exist. `health_check_type` is `ovirt` or `lb`,
  `health_check_grace_period` 0..7200 s; `instance_maintenance_policy` is `null` or
  `{min_healthy_percentage: 0..100, max_healthy_percentage: 100..200}` (not both 100, at most 100
  apart). `max_instance_lifetime` is `null` / `0` (no limit) or 86400..31536000 s. `PATCH`
  changes the fields given; `instance_maintenance_policy: null` removes it. While an instance
  refresh is active, `launch_template_id` and `launch_template_version` cannot change (409).
- Instances: `launch_template_id` and `launch_template_version` are the version the VM was
  created with. `health_status` is `Healthy` or `Unhealthy` (with `health_status_reason`);
  `replacement_of` is the VM a replacement replaces, until it is in service;
  `rebalance_recommended_at` is set while the instance is scheduled to be replaced (instance
  refresh, maximum instance lifetime).

The 1.x paths (`/autoscaling_groups`, `/scaling_rules`, ...) are gone.

### Authentication

Every `/v2` path but `/v2/tokens` and `/v2/lifecycle-actions/{token}/...` needs an SSO token of the engine, as
`Authorization: Bearer <token>` or `X-Auth-Token: <token>`; without one the answer is 401, for
a user `[AUTH] auth-plugin` does not allow 403. `/healthz` and `/metrics` are open.
`/v2/instances/{vm_id}/metadata` and `.../complete-lifecycle-action` also take the instance
token of that VM, and the metadata the role `[AUTH] metadata-reader-role-id`.

- The WebAdmin plugin passes the session token of WebAdmin on. Scripts get one from
  `POST /v2/tokens` with `{"username": "admin@internal", "password": "..."}`.
- `auth-plugin = role` (default): users that have the role `admin-role-id` (SuperUser by
  default), on the System object, or with `admin-role-scope = any` on any object, also through
  a group. `group`: members of the group whose `admin-group-attribute-name` is
  `admin-group-attribute-value`. `username`: only `admin-user-name`.
- The check asks the SSO token-info with the SSO client of the service; for a token of another
  client (WebAdmin) the engine REST API is asked as that user. A successful check is remembered
  for `token-cache-seconds`.
- `ovirt-autoscaling-setup sso` (on the engine host, as root) registers the SSO client with
  `ovirt-register-sso-client-tool`, callback prefix `https://<engine>/ovirt-autoscaling-api/`,
  and writes `[AUTH] sso-client-id` and `sso-client-secret` to `conf.d/30-auth.conf` (mode 0640).
  A re-run keeps the client; `--force` registers it with a new secret, after which ovirt-engine
  has to be restarted (it keeps secrets it has used).

```bash
TOKEN=$(curl -s --cacert /etc/pki/ovirt-engine/ca.pem -H 'Content-Type: application/json' \
  -d '{"username": "admin@internal", "password": "..."}' "$URL/v2/tokens" | jq -r .token)
curl -s -H "Authorization: Bearer $TOKEN" "$URL/v2/groups"
```

The authorization plugins are ported from ovirt-provider-ovn (`provider/auth/plugins/ovirt`).

### Setting the desired capacity

`POST /v2/groups/{id}/set-desired-capacity` with
`{"desired_capacity": 5, "honor_cooldown": false}`, like AWS SetDesiredCapacity: the active
controller creates or drains instances to match within a cycle.

- 422 outside `[min_size, max_size]`; 409 for a group being deleted.
- `honor_cooldown: true` refuses (409) a change in the direction the group is in its cooldown
  for (the timer a scaling rule set after it scaled); by default the cooldown is ignored.
- In the `metrics` mode the rules may change it again on the next cycles.

### Removing a specific instance

`DELETE /v2/instances/{vm_id}` removes this VM instead of one the controller would choose (202):

| Query parameter | `true` | `false` (default) |
|---|---|---|
| `force` | the VM is deleted right away: no termination notice, no lifecycle hooks, no drain | the whole path: termination notice, terminating hooks, drain (a Kubernetes node: cordoned, pods evicted), then deletion |
| `decrement_desired_capacity` | `desired_capacity` is lowered by one, the group shrinks (409 at `min_size`) | the group creates a replacement |

The protection from scale in does not stop it. `POST /v2/instances/{vm_id}/detach` keeps the VM
running instead (see [docs/lifecycle.md](docs/lifecycle.md#removing-and-detaching-an-instance)).

To scale a group down by a VM of your choice (the VM `<naming_template>-abc123` is the
instance whose `id` ends with `abc123`):

```bash
AUTH="Authorization: Bearer $TOKEN"
VM_ID=$(curl -s -H "$AUTH" "$URL/v2/instances" | jq -r '.[] | select(.id | endswith("abc123")) | .instance_id')
curl -X DELETE -H "$AUTH" "$URL/v2/instances/$VM_ID?decrement_desired_capacity=true"
```

The request is stored with the instance (`termination_requested`), so it does not matter
which API instance gets it, and the active controller carries it out, also after a restart.
It is never cancelled, also not when the group needs capacity again: a new VM is created
instead. A scaler that sets `desired_capacity` (e.g. from a queue) may raise it again.

## Development

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt -e .
.venv/bin/ruff check .
.venv/bin/pytest                         # unit tests
```

The DB scenarios run on the database in `TEST_DATABASE_URL` (CI runs all three):

```bash
docker run -d --rm -p 55432:5432 -e POSTGRES_PASSWORD=test postgres:16
TEST_DATABASE_URL=postgresql://postgres:test@localhost:55432/postgres .venv/bin/pytest

docker run -d --rm -p 53306:3306 -e MARIADB_ROOT_PASSWORD=test -e MARIADB_DATABASE=test mariadb:11
TEST_DATABASE_URL=mariadb://root:test@127.0.0.1:53306/test .venv/bin/pytest

TEST_DATABASE_URL=sqlite:////tmp/ovirt-autoscaling-test.db .venv/bin/pytest
```

The channels of notifications are tested against LocalStack (SNS, SQS) and RabbitMQ when their
URLs are given (CI starts both); a webhook receiver in the tests checks the signature:

```bash
docker run -d --rm -p 54566:4566 localstack/localstack:4
docker run -d --rm -p 55672:5672 rabbitmq:4
LOCALSTACK_URL=http://localhost:54566 RABBITMQ_URL=amqp://guest@localhost:55672/ \
  .venv/bin/pytest tests/test_notifications.py
```

After a change of the API, regenerate the contract (CI and a test check it is up to date):
`python -m ovirt_autoscaling.api.openapi`. `tests/test_auth.py` fakes the SSO and the REST API
of the engine with aioresponses.

A new migration: `alembic revision --autogenerate -m "..."` with
`OVIRT_AUTOSCALING__DATABASE__URL` pointing to a database at the newest revision. Use the types
of `ovirt_autoscaling/db/types.py`, so it works on all three databases, and check it with
`alembic check` on each of them.

## License

GNU General Public License, version 2 ([LICENSE](LICENSE)). The authorization plugins in
`ovirt_autoscaling/auth` are ported from ovirt-provider-ovn (GPLv2 or later) and keep its
copyright notice. Contributors are listed in [AUTHORS](AUTHORS).
