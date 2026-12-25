# oVirt autoscaling

FastAPI service with a background controller that keeps groups of oVirt VMs
(GitLab runners, Jenkins agents, generic workers) at the capacity they need.

- **API** (`main.py`): groups, scaling rules, cluster profiles, instances. Used by the
  oVirt WebAdmin plugin (`ovirt-autoscaling-gui`) and the `ovascale` Terraform provider.
- **Controller** (`scaling_controller.py`): every `SCALING_CONTROLLER_INTERVAL` seconds it
  reconciles every group (only one controller per database is active, see *Leader lock*).

## How a group is scaled

`desired_capacity` is the single target. It is changed through the API (Terraform,
external queue-based scalers) and by the scaling rules; the controller makes the number
of *serving* instances match it.

Each cycle, per group:

1. `desired_capacity` is clamped to `[min_size, max_size]` and to what the cluster
   profile (`cpu_max` vCPUs, `ram_max` GiB) can hold.
2. If serving instances are missing while some are draining, the drain is cancelled
   first (Jenkins agents are brought back online) instead of creating new VMs
   (never for instances removed via API, see *Removing a specific instance*).
3. Draining instances without running jobs are deleted (in the background).
4. Serving instances are created or drained until they match `desired_capacity`.
   A gap caused only by failed instances lowers `desired_capacity` instead of
   retrying forever (at `min_size` a replacement is created).
5. Scaling rules (decision logic: `scaling_policy.py`):
   - `>` / `>=` rules scale up by `adjustment_value` when the metric is above the
     threshold; with several triggered rules the largest adjustment wins. A scale-up is
     postponed by the rate limit and when instances still being provisioned are
     expected to absorb the load (unless the load is above
     `threshold * CRITICAL_THRESHOLD_MULTIPLIER`).
   - `<` / `<=` rules scale down by `adjustment_value` (hard scale-down).
   - A `>` rule whose metric is below `threshold / SOFT_SCALE_DOWN_DIVISOR` removes one
     instance (soft scale-down, if `soft_scale_down_enabled`).
   - Scale-up always wins. A rule that could not be evaluated (Prometheus unreachable,
     no mature instances, ...) blocks any scale-down: missing data is never read as 0% load.
   - Scale-down waits for the cooldown (`evaluation_period * SCALING_DOWN_COOLDOWN_FACTOR`
     after the last scale action and after the last provisioned instance) and for
     instances still being provisioned.

Removing an instance is a two-phase drain: the idle instance with the lowest load is
marked `terminating` (its Jenkins agents are taken offline first; if that fails it is not
drained), and it is deleted once it has no running jobs. If its jobs cannot be checked,
it is deleted when its VM is down, or after `DRAIN_UNREACHABLE_TIMEOUT_MINUTES`.

A new VM gets its own preallocated copies of the template's disks (`OVIRT_DISK_PREALLOCATED`), so it does not depend on the template: a template can be made from it with a plain copy, and the storage holds the full disk size from the start. Making a template from a thin VM (qcow2 layers on its template) hung on GlusterFS.

A new instance gets its DB id first, the VM is created as
`<naming_template>-<last 6 chars of the id>`, started, and provisioned by the Jenkins job
`JOB_NAME` (`VM_NAMES`, `VM_IPS`, `LOCATION`, `ROLE`, `ENVIRONMENT`). Any failure marks it
`failed`; the watchdog removes failed instances and the group gets a replacement.
After a restart, instances that were being provisioned are resumed: a Jenkins build still
running for the VM is awaited instead of starting a new one.

## Kubernetes node groups

A group with `kubernetes_node: true` holds Kubernetes nodes of the cluster in `K8S_API_URL`.
The provisioning job joins every VM under its VM name, so the Node name is the VM name.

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
  Ready (at most `K8S_NODE_DELETE_TIMEOUT` seconds later). A drain blocked for longer
  than `K8S_DRAIN_WARN_MINUTES` sends a warning to oVirt events. When the Kubernetes API is
  unreachable the node keeps draining; it is deleted without its pods being evicted only when
  its VM is down or gone. A cancelled drain uncordons the node.
- **Other removals** (group deletion, `DELETE /instances/{id}` without `drain`, failed instances)
  delete the VM right away and then the Node object, again once it is no longer Ready.
- **VM size.** `vm_cpu` (vCPUs, as cores of one socket) and `vm_ram` (GiB) replace the
  template's size for new VMs, so one template serves several node profiles. The memory is
  fully guaranteed (no ballooning). The cluster profile limit is computed with this size.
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
```

Example: a vCluster node group of 8 vCPU / 16 GiB nodes that grows above 80 % requests and
shrinks below 40 %.

```json
{"name": "dal2-vcluster-demo", "naming_template": "dal2-vcluster-demo", "template_id": "<template>",
 "cluster_configuration_profile_id": "<profile>", "min_size": 1, "max_size": 4, "desired_capacity": 1,
 "ansible_role": "k8s-worker", "soft_scale_down_enabled": false,
 "kubernetes_node": true, "vm_cpu": 8, "vm_ram": 16}
```

Rules: `cpu_requests > 80` and `ram_requests > 80` (`adjustment_value` 1), `cpu_requests < 40`
and `ram_requests < 40`, `evaluation_period` 3.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5432/postgres` | Postgres (asyncpg) |
| `OS_AUTH_URL`, `OS_USERNAME`, `OS_PASSWORD`, `OS_CACERT` | — | oVirt API (required) |
| `PROMETHEUS_URL` | `http://localhost:9090` | Prometheus with libvirt exporter metrics |
| `PROMETHEUS_TIMEOUT` | `10` | Seconds per query |
| `K8S_API_URL`, `K8S_TOKEN` | — | Kubernetes API and ServiceAccount token for `kubernetes_node` groups |
| `K8S_CA_DATA` | — | Base64 PEM of the cluster CA, as `certificate-authority-data` in a kubeconfig; the system CAs without it |
| `K8S_TIMEOUT` | `10` | Seconds per Kubernetes API request |
| `K8S_DRAIN_WARN_MINUTES` | `30` | Warn when a node drain takes longer |
| `K8S_NODE_DELETE_TIMEOUT` / `K8S_NODE_DELETE_INTERVAL` | `300` / `10` | After the VM is deleted, how long / how often to wait for its node to leave Ready before deleting the Node object |
| `JENKINS_URL` | `https://jenkins.xtools.tv` | Jenkins for provisioning and agent checks |
| `JENKINS_USER`, `JENKINS_TOKEN` | — | Jenkins API user and token |
| `JOB_NAME` | `staging/ovirt-autoscaling/vm-rollup` | Provisioning job |
| `LOCATION`, `ENVIRONMENT` | — | Passed to the provisioning job |
| `JENKINS_MAX_RETRIES` / `JENKINS_RETRY_DELAY` | `3` / `60` | Provisioning attempts / seconds between them |
| `JENKINS_QUEUE_TIMEOUT` / `JENKINS_BUILD_TIMEOUT` | `300` / `1800` | Seconds to wait for the build to start / finish |
| `JENKINS_BUILD_LOOKUP_DEPTH` | `50` | Recent builds scanned to find the build of a VM |
| `JENKINS_NODES_CACHE_TTL` | `15` | Seconds the Jenkins node list is cached |
| `JOB_CHECK_TIMEOUT` | `5` | Seconds per job check request |
| `GITLAB_RUNNER_METRICS_PORT` | `9252` | GitLab runner metrics port |
| `SCALING_CONTROLLER_INTERVAL` | `30` | Seconds between controller cycles |
| `SCALING_VM_START_RETRIES` / `SCALING_VM_START_DELAY` | `30` / `15` | VM start attempts / seconds between them |
| `SCALING_DOWN_COOLDOWN_FACTOR` | `3` | Scale-down cooldown = `evaluation_period` × factor |
| `SOFT_SCALE_DOWN_DIVISOR` | `10` | Soft scale-down below `threshold / divisor` |
| `CRITICAL_THRESHOLD_MULTIPLIER` | `1.5` | Scale up despite pending instances above `threshold × multiplier` |
| `SCALE_UP_RATE_LIMIT_COUNT` / `SCALE_UP_RATE_LIMIT_WINDOW` | `2` / `12` | Max instances created per window (minutes) |
| `METRICS_MATURITY_BUFFER_MINUTES` | `1` | An instance is measured after `evaluation_period` + buffer since provisioning |
| `FAILED_INSTANCE_CLEANUP_MINUTES` | `10` | Failed instances older than this are deleted |
| `PROVISION_HARD_TIMEOUT_MINUTES` | `120` | Unprovisioned instances older than this are deleted |
| `DRAIN_UNREACHABLE_TIMEOUT_MINUTES` | `30` | A draining instance whose jobs cannot be checked is deleted after this |
| `WATCHDOG_INTERVAL` / `ORPHAN_CLEANUP_INTERVAL` | `60` / `300` | Seconds between failed-instance / orphaned-row cleanups |
| `OVIRT_VM_READY_TIMEOUT` / `OVIRT_VM_READY_INTERVAL` | `1800` / `5` | Waiting for a new VM to leave `image_locked` (copying preallocated disks takes time) |
| `OVIRT_DISK_PREALLOCATED` | `true` | A new VM gets its own preallocated (raw, not sparse) copies of the template's disks instead of thin qcow2 layers on top of them |
| `OVIRT_VM_IP_TIMEOUT` | `600` | Waiting for the VM IP (guest agent) |
| `OVIRT_SHUTDOWN_RETRIES` / `OVIRT_SHUTDOWN_TIMEOUT` | `3` / `60` | Graceful shutdown attempts / seconds each, then force stop |
| `NOTIFICATION_THROTTLE_SECONDS` | `3600` | Repeated warnings (limit reached, all busy) go to oVirt events at most this often |
| `LEADER_LOCK_ID` | `4242001` | Postgres advisory lock key |
| `OVIRT_CONNECTIONS` | `4` | Parallel oVirt API connections (one per worker thread) |
| `OVIRT_REQUEST_TIMEOUT` | `120` | Seconds per oVirt API request |
| `THREAD_POOL_SIZE` | `32` | Threads for python-jenkins calls and DNS resolution |
| `API_HOST` / `API_PORT` | `0.0.0.0` / `8000` | API listen address |
| `API_RELOAD` | `false` | uvicorn auto-reload (development only) |
| `LOG_LEVEL` | `INFO` | |

## Deployment

```bash
docker compose build
docker compose run --rm autoscaler python3 -m db.migrate   # apply DB migrations
docker compose up -d
```

Migrations live in `alembic/versions`; run `python3 -m db.migrate` on every deploy. It is
`alembic upgrade head`, except for a database whose revision is not in `alembic/versions` (or
that has tables but no revision): hosts set up before the migrations were in git generated their
own, e.g. lon2's `35c68715c330`. For such a database it stamps the newest revision whose tables
and columns all exist, then applies the migrations after it; if no revision matches, it stops.
The image has a `HEALTHCHECK` on `/healthz`.

### From GitLab CI

A `master` pipeline has, after `test`, a manual `deploy-<location>` job per location (for
now `dal2` and `lon2`): it uploads the commit and a generated `.env` to
`<location>-ovirt-tools` over ssh (`deploy/deploy.sh`), and the host builds the image as
`ovirt-autoscaling:<commit sha>`, applies the migrations and recreates the autoscaler
container, waiting until it is healthy (`deploy/remote.sh`). The project has no container
registry, so there is no separate build job: every host builds its own image, and a failed
build leaves the running stack as it is. Postgres is recreated only when its configuration
changes. Older `ovirt-autoscaling` images are removed.

- The stack lives in `/opt/ovirt-autoscaling`; the previous deploy is kept as
  `/opt/ovirt-autoscaling.prev`, the deployed commit is in `REVISION`.
- The deploy stops before it builds anything when the host runs another deployment of the
  autoscaler: a container of the compose project `ovirt-autoscaling` started elsewhere, a
  container of another project with `OS_AUTH_URL`, or, while there is no volume
  `ovirt-autoscaling_pgdata`, a Postgres container of another project or another `pgdata`
  volume. A stack set up by hand has to be moved to `/opt/ovirt-autoscaling`, its data to
  `ovirt-autoscaling_pgdata`, before the first deploy.
- `.env` is generated on every deploy, so do not edit it on the host: settings come from
  `deploy/common.env` and `deploy/<location>.env`, the engine CA certificate from
  `deploy/<location>.cer`, secrets from CI/CD variables, `AUTOSCALER_IMAGE` (the image
  tag) from the commit. A host-local `docker-compose.override.yaml` is kept.
- Staging locations (`dal2`, `nyc`) deploy from the `dal2-terraform` runners,
  production ones (`lon2`, `ams2`) from the `common` runners.
- Rollback: Operate → Environments → re-deploy an earlier deployment. Migrations are
  not rolled back.

| CI/CD variable | Environment scope | |
|---|---|---|
| `OS_PASSWORD` | per location | password of `OS_USERNAME` |
| `POSTGRES_PASSWORD` | per location | the password the database volume was created with |
| `JENKINS_TOKEN` | all | API token of `JENKINS_USER` |
| `DEPLOY_SSH_KEY` | all | type File; its public key is in `authorized_keys` of `root` on the hosts |

A new location needs `deploy/<location>.env` and `deploy/<location>.cer`, the host key
line in `deploy/known_hosts` (without it the host key is not verified), a
`deploy-<location>` job extending `.deploy` and `.staging` or `.production`, and its
per-location variables.

### Leader lock

The controller takes the Postgres advisory lock `LEADER_LOCK_ID` and only acts while it
holds it, so a second instance against the same database (a redeploy overlap, a local
run) stays on standby. The API is served by every instance. A controller that loses the
lock to another one cancels its work in progress; the new leader resumes it.

### Health and metrics

- `GET /healthz`: 200 while the controller loop is alive, 503 otherwise
- `GET /metrics`: Prometheus metrics (`ovirt_autoscaler_up`, `ovirt_autoscaler_leader`,
  `ovirt_autoscaler_group_desired_capacity`, `ovirt_autoscaler_group_instances{state}`,
  `ovirt_autoscaler_actions_total`, ...)

## API notes

- Ids in paths are UUIDs; anything else returns 422. `/instances/{id}` is the oVirt VM id.
- Rules: `metric_name` is `cpu` or `ram`, `comparison_operator` one of `>`, `>=`, `<`, `<=`,
  `evaluation_period` and `adjustment_value` > 0, `threshold` in (0, 100].
- Groups: `min_size <= max_size`, sizes >= 0; `desired_capacity` is clamped by the controller.

### Removing a specific instance

`DELETE /instances/{id}` removes this VM instead of one the controller would choose (202):

| Query parameter | `true` | `false` (default) |
|---|---|---|
| `drain` | Jenkins agents go offline, the VM is deleted once it has no running jobs | the VM is deleted right away, running jobs are interrupted |
| `decrement_desired_capacity` | `desired_capacity` is lowered by one, the group shrinks (409 at `min_size`) | the group creates a replacement |

To scale a group down by a VM of your choice (the VM `<naming_template>-abc123` is the
instance whose `id` ends with `abc123`):

```bash
VM_ID=$(curl -s "$URL/instances" | jq -r '.[] | select(.id | endswith("abc123")) | .instance_id')
curl -X DELETE "$URL/instances/$VM_ID?drain=true&decrement_desired_capacity=true"
```

The request is stored with the instance (`termination_requested`), so it does not matter
which API instance gets it, and the active controller carries it out, also after a restart.
It is never cancelled, also not when the group needs capacity again: a new VM is created
instead. A scaler that sets `desired_capacity` (e.g. from a queue) may raise it again.

## Development

```bash
pip install -r requirements-dev.txt
ruff check .
pytest                                   # unit tests
docker run -d --rm -p 55432:5432 -e POSTGRES_PASSWORD=test postgres:16
TEST_DATABASE_URL=postgresql+asyncpg://postgres:test@localhost:55432/postgres pytest   # + DB scenarios
```
