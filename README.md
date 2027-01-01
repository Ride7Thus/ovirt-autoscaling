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
- **Monitoring** ([docs/monitoring.md](docs/monitoring.md)): Prometheus metrics of the service
  and its groups, with alert rules.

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
has been in service for the whole period (+ `metrics-maturity-buffer-minutes`).

| Source | Where from | Notes |
|---|---|---|
| `prometheus` (default) | libvirt exporter metrics in `[PROMETHEUS] url`, VMs matched by name (the label `domain`) | Needs a libvirt exporter with the metrics below on every hypervisor and a `scrape_interval` of at most 15 s |
| `dwh` | `ovirt_engine_history.vm_samples_history` (`cpu_usage_percent`, `memory_usage_percent`, as WebAdmin shows them), VMs matched by id; per VM averaged, then over the VMs | DWH stores a sample about once a minute: `evaluation_period` is at least 2 (the API refuses less, older rules are read over 2 minutes). Needs ovirt-engine-dwh installed and running |

`ovirt-autoscaling-setup metrics --dwh` reads the DWH database address that engine-setup wrote
for the engine (`/etc/ovirt-engine/engine.conf.d/10-setup-dwh-database.conf`), tries a query
and writes `[METRICS]` and `[DWH]` to `conf.d/20-metrics.conf` (mode 0640); `--dwh-url` takes
another address. `metrics --prometheus URL` switches back. Restart the service afterwards.

**The libvirt exporter.** Exporters name their metrics differently. The service queries
`libvirt_domain_vcpu_time_seconds_total` for `cpu`, `libvirt_domain_info_maximum_memory_bytes`
and `libvirt_domain_memory_stats_usable_bytes` for `ram`. Checked with
[inovex/prometheus-libvirt-exporter](https://github.com/inovex/prometheus-libvirt-exporter)
2.7.0. The usable memory comes from the balloon driver of the guest: without it a `ram` rule
has no data.

**`ram` is not the same in both sources**, so review the thresholds of `ram` rules when you
switch. Prometheus counts as used what the guest could not give to a new program (the memory
of the VM less `MemAvailable`). DWH takes the value of vdsm, which counts the whole page cache
as free. On our test the same VM had 29 % in Prometheus and 18 % in DWH; `cpu` was equal.

The same source ranks the instances by their load over the last 3 minutes when the group
shrinks; an instance without data counts as fully loaded.

### Removing instances

When a group shrinks, instances that have not been in service yet go first (never ones
protected from scale in): their launch is cancelled and the VM is deleted right away, without a
termination notice or terminating hooks.

Removing an instance in service takes several cycles. The candidate (never one protected from
scale in; an instance of an older launch template version first, then the lowest load) gets the
termination notice of the group (`termination_notice_seconds`, default 120): it no longer
counts, but the VM works until `termination_time`, and the removal is cancelled if the group
needs the capacity again meanwhile. Then its load balancer members take no new connections for
the deregistration delay of their pools, the terminating lifecycle hooks run (a client drains
what it runs there, see *Clients that look after their instances*), the VM is deleted, and
last its members. See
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
instances and the group gets a replacement. An engine that does not answer (it is being
restarted) is not a failure: the launch waits for it for up to 10 minutes and goes on. After a
restart of this service, instances that were still starting are resumed with the version they
were created with.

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

### Networks and security groups

A group may name the networks of its NICs and the security groups of ovirt-provider-ovn for
their ports (`network_interfaces`), like the subnets of an AWS group. For each NIC the service
keeps a vNIC profile of its own, `asg-<group>-<nic>`, with the security groups in its custom
property `SecurityGroups`. New VMs get this profile instead of the launch template's. Changed
security groups apply to the ports of the running VMs at once. VMs on a former network are
replaced by an instance refresh. See [docs/networks.md](docs/networks.md).

### Affinity groups

A group may keep its VMs on different hosts, or on one (`affinity`), like a placement group of
AWS. The service makes the affinity group `asg-<group>` for that and removes it with the group,
or it puts the VMs in existing affinity groups of the cluster. A VM no host is suitable for, under
a hard rule or because the hosts are full or down, waits for one and is not replaced. See [docs/affinity.md](docs/affinity.md).

## Clients that look after their instances

The service calls no API of what runs in the VMs: it scales, and it tells. A client whose
instances need more than a VM, e.g. a Kubernetes service whose worker nodes are a group, does
that part itself with the API and the notifications, as with AWS Auto Scaling. Up to 2.0 the
service drained Kubernetes nodes itself; from 2.1 a client does:

| The client needs | It uses |
|---|---|
| a new instance to be in service only once it is ready (a node Ready) | a launching lifecycle hook: it completes the action with `CONTINUE`, or `ABANDON` for a VM that never became ready (the group launches another). The `InstanceToken` of the message reads the metadata of the VM ([docs/metadata.md](docs/metadata.md)). An instance refresh counts a new VM healthy only once its launching hooks are completed, it has warmed up and its pool members are in service |
| to prepare an instance before it goes (cordon and drain a node) | a terminating lifecycle hook. It comes after the termination notice and after the drain of the load balancer members ([docs/load-balancing.md](docs/load-balancing.md)); the VM is deleted once the action is completed (`CONTINUE`) or its timeout has run out. A long drain extends the wait with `POST /v2/instances/{vm_id}/record-lifecycle-action-heartbeat` (or the `HeartbeatUrl` of the message); the lifecycle actions of an instance are in `GET /v2/instances/{vm_id}/lifecycle-actions` |
| to size the group by its own measure (the requests of the pods) | `scaling_mode: manual` and `POST /v2/groups/{id}/set-desired-capacity`; to remove a given instance, `DELETE /v2/instances/{vm_id}?decrement_desired_capacity=true` |
| to keep some instances (a node with local volumes) | `POST /v2/instances/{vm_id}/set-protection`, `new_instances_protected_from_scale_in` of the group |
| to clean up after an instance (the Node object) | the `autoscaling:EC2_INSTANCE_TERMINATE` notification of the group: it comes for every removal, also for those without terminating hooks (see [docs/lifecycle.md](docs/lifecycle.md#removals-without-terminating-hooks)) |

`cpu` and `memory_gb` of a launch template version replace the size of the template, so one
template serves several node profiles. Upgrading to 2.1 deletes the scaling policies on
`cpu_requests` and `ram_requests` and the `kubernetes_node` flag of groups, with a warning in the
log for each policy.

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
| `API` | `metrics-token` | — | When set, `/metrics` needs `Authorization: Bearer <token>`; open otherwise |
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
| `OVIRT` | `password-file` | — | The password as the first line of a file instead of `password` (not both); `ovirt-autoscaling-setup engine-user` writes it, see *The engine user of the service* |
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
| `CONTROLLER` | `interval` | `30` | Seconds between controller cycles |
| `CONTROLLER` | `vm-start-retries` / `vm-start-delay` | `30` / `15` | VM start attempts / seconds between them; a VM that waits for a host has no limit |
| `CONTROLLER` | `scale-down-cooldown-factor` | `3` | Scale-down cooldown = `evaluation_period` × factor |
| `CONTROLLER` | `soft-scale-down-divisor` | `10` | Soft scale-down below `threshold / divisor` |
| `CONTROLLER` | `critical-threshold-multiplier` | `1.5` | Scale up despite starting instances above `threshold × multiplier` |
| `CONTROLLER` | `scale-up-rate-limit-count` / `scale-up-rate-limit-window` | `2` / `12` | Max instances created per window (minutes) |
| `CONTROLLER` | `metrics-maturity-buffer-minutes` | `1` | An instance is measured after `evaluation_period` + buffer since it is in service |
| `CONTROLLER` | `failed-instance-cleanup-minutes` | `10` | Failed instances older than this are deleted |
| `CONTROLLER` | `provision-hard-timeout-minutes` | `120` | Instances not in service after this long are deleted |
| `CONTROLLER` | `watchdog-interval` / `orphan-cleanup-interval` | `60` / `300` | Seconds between failed-instance / orphaned-row cleanups |
| `CONTROLLER` | `notification-throttle-seconds` | `3600` | Repeated warnings (limit reached, a VM that cannot be deleted, ...) go to oVirt events at most this often |
| `CONTROLLER` | `leader-lease-ttl` | `0` | Seconds the leader lease lasts without renewal; `0`: 3 × `interval` |
| `CONTROLLER` | `thread-pool-size` | `32` | Threads for other synchronous calls (DNS resolution, ...) |
| `CONTROLLER` | `activity-retention-days` | `42` | Activities of the groups older than this are deleted |
| `CONTROLLER` | `health-check-interval` | `30` | Seconds between the health checks of a group (see [docs/load-balancing.md](docs/load-balancing.md#health-checks)) |
| `CONTROLLER` | `unknown-vm-timeout` | `600` | Seconds a VM may be `unknown` (the engine does not reach its host) before it is replaced; `0`: on two checks in a row, like a VM that is down |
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
ovirt-autoscaling-setup engine-user           # its own engine user: see The engine user of the service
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
`vm_ram`; `ansible_role` and `kubernetes_node` are dropped, and rules on `cpu_requests` /
`ram_requests` are skipped. The target has to be empty; stop the 1.x service first, the groups
own its VMs.

Group names are unique from 2.1. The migration to 2.1 (and `db import`) renames the groups that
share a name: the oldest keeps it, the others get the first 8 characters of their id appended
(`web-1a2b3c4d`), or their whole id when that is taken too; a warning in the log names each
one. The names of the VMs do not change (they come from `naming_template`). Whoever relies on
group names (Prometheus rules, notification handlers) can rename such groups before upgrading.

### Secrets in the database

The secrets the API takes (the `secret` of notification targets) are stored encrypted with a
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

### The engine user of the service

The service works in the engine as `[OVIRT] username`. Like ovirt-ovn-metadata-agent, it gets a
user of its own instead of `admin@internal`. On the engine host:

```bash
ovirt-autoscaling-setup engine-user           # asks for the password of admin@internal
systemctl restart ovirt-autoscaling
```

The command can be run again at any time and changes only what is missing.

1. **The user.** `ovirt-aaa-jdbc-tool user add ovirt-autoscaling` (profile `internal`). Its
   password is random and valid for 10 years.
2. **The password file.** The password goes to `/etc/ovirt-autoscaling/engine.secret` (mode 0640,
   group `ovirt-autoscaling`) and is never printed. A user that exists keeps its password;
   `--rotate` gives it a new one. Then restart the service.
3. **The engine side, as the administrator** (`--admin-user`, `--admin-password-file`):
   - the user is added to the engine;
   - the role `AutoscalingService` gets exactly the permits below (missing ones are added, others
     removed);
   - the user gets the role on the whole system. An administrative role on the system lets the
     user read every object, like `ReadOnlyAdmin`, whose only permit is `login`.
4. **The configuration.** `conf.d/40-ovirt.conf` gets `[OVIRT] username =
   ovirt-autoscaling@internal` and `password-file`. A former file is kept as `40-ovirt.conf.bak`.
   An `[OVIRT] password` left in another file is reported: with `password-file` it is a
   configuration error.

The account used before stays the one for ovirt-provider-ovn, as `[LOAD_BALANCING] username` /
`password` in the same file. engine-setup lets only `admin@internal` change OVN
(`auth-plugin=auth.plugins.ovirt:AuthorizationByUserName`), and that includes the members of
load balancers. To drop the admin password from the service, switch the provider to
`AuthorizationByRole` with a role that `ovirt-autoscaling` has too, then remove those lines.

Permits of the role AutoscalingService:

| Permit | Why |
|---|---|
| `login` | Log in |
| `create_vm` | Launch a VM from the template of a launch template version |
| `delete_vm` | Terminate a VM |
| `edit_vm_properties` | CPU, memory and the initialization (cloud-init, ignition, sysprep) of a new VM |
| `edit_admin_vm_properties` | Placement of a new VM: pinned hosts |
| `change_vm_custom_properties` | Custom properties of a launch template version |
| `run_vm` | Start a new VM |
| `stop_vm` | Power a VM off before it is removed |
| `shut_down_vm` | Shut a VM down before it is removed |
| `configure_vm_network` | The vNIC profiles of a version on the NICs of a new VM |
| `configure_vm_storage` | The disks of a new VM |
| `create_disk` | The disks cloned from the template |
| `attach_disk` | The disks cloned from the template |
| `edit_disk_properties` | Grow a disk to `disk_size_gb` |
| `delete_disk` | The disks of a removed VM |
| `assign_cpu_profile` | The CPU profile of a version |
| `manipulate_affinity_groups` | Affinity groups of a version and of a group |
| `tag_management` | Affinity labels of a version |
| `inject_external_events` | Events of the service in the engine |
| `consume_quota` | Data centers that enforce quota |
| `create_network_vnic_profile` | The vNIC profile of a group (its network and security groups) |
| `configure_network_vnic_profile` | The vNIC profile of a group (its network and security groups) |
| `delete_network_vnic_profile` | The vNIC profile of a group (its network and security groups) |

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
- `GET /metrics`: Prometheus metrics of the service, its groups and scaling policies, launches,
  failures, notifications and requests to the engine; open unless `[API] metrics-token` is set

All metrics, the scrape configuration and alert rules: [docs/monitoring.md](docs/monitoring.md).

## API v2

The contract is [docs/openapi/autoscaling-v2.yaml](docs/openapi/autoscaling-v2.yaml) (generated
from the code, the GUI is built against it); the service also serves it at `/docs` and
`/openapi.json`.

| Path | Methods |
|---|---|
| `/v2/tokens` | `POST` user name and password → SSO token (no token needed) |
| `/v2/info` | `GET` version, metrics source, minimum `evaluation_period`, controller state |
| `/v2/groups`, `/v2/groups/{id}` | `GET`, `POST` (409 for a name another group has); `GET`, `PATCH`, `DELETE` (202: the controller deletes the VMs, then the group) |
| `/v2/groups/{id}/set-desired-capacity` | `POST`, see below |
| `/v2/groups/{id}/suspend-processes`, `.../resume-processes` | `POST`: unhealthy instances are not replaced (`ReplaceUnhealthy`), or not checked (`HealthCheck`), see [docs/load-balancing.md](docs/load-balancing.md#suspended-processes) |
| `/v2/groups/{id}/instances` | `GET` |
| `/v2/groups/{id}/policies`, `/v2/policies/{id}` | scaling policies (the rules of the `metrics` mode): `GET`, `POST`; `GET`, `PATCH`, `DELETE` |
| `/v2/cluster-profiles`, `/v2/cluster-profiles/{id}` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (409 while a group uses it) |
| `/v2/launch-templates`, `/v2/launch-templates/{id}` | `GET`, `POST` (with version 1); `GET`, `PATCH` (`name`, `description`, `default_version`), `DELETE` (409 while a group uses it) |
| `/v2/launch-templates/{id}/versions`, `.../versions/{version}` | `GET` (newest first), `POST` (`source_version` + the fields that change); `GET` (number, `$Default`, `$Latest`), `DELETE` (409 for the default and the latest version and for one a group or an instance uses) |
| `/v2/instances?autoscaling_group_id=`, `/v2/instances/{vm_id}` | `GET`; `GET`, `DELETE`, see below |
| `/v2/instances/{vm_id}/set-protection`, `.../detach` | `POST`: scale-in protection; take the instance out of its group, the VM keeps running |
| `/v2/instances/{vm_id}/set-health`, `.../enter-standby`, `.../exit-standby` | `POST`: mark it unhealthy (it is replaced) or healthy again; standby and back |
| `/v2/groups/{id}/load-balancers`, `/v2/load-balancer-attachments/{id}`, `.../members` | `GET`, `POST` (pool, port, subnet); `PATCH` (`deregistration_delay`), `DELETE` (202: the members drain, then go); `GET` |
| `/v2/instances/{vm_id}/lifecycle-actions`, `.../complete-lifecycle-action`, `.../record-lifecycle-action-heartbeat` | `GET`; `POST`; `POST` (both also with the instance token of the VM) |
| `/v2/instances/{vm_id}/metadata` | `GET` the metadata of the instance, for the instance (its instance token), the hypervisors (`[AUTH] metadata-reader-role-id`) and users ([docs/metadata.md](docs/metadata.md)) |
| `/v2/groups/{id}/lifecycle-hooks`, `/v2/lifecycle-hooks/{id}` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` |
| `/v2/lifecycle-actions/{token}/complete`, `.../heartbeat` | `POST`, with the token of the action instead of an SSO token |
| `/v2/notification-targets`, `/v2/notification-targets/{id}`, `.../test` | `GET`, `POST`; `GET`, `PATCH`, `DELETE` (409 while used); `POST` |
| `/v2/groups/{id}/notifications`, `.../notifications/{target_id}` | `GET`; `PUT`, `DELETE` |
| `/v2/groups/{id}/activities?limit=`, `/v2/activities?limit=` | `GET`, newest first: of the group, of all groups |
| `/v2/groups/{id}/instance-refreshes`, `/v2/instance-refreshes/{id}`, `.../cancel`, `.../rollback` | `GET` (newest first), `POST` (201; 409 while one is active); `GET`; `POST`; `POST` |

Lifecycle hooks, notifications and activities: [docs/lifecycle.md](docs/lifecycle.md). Load
balancers, health, replacement and standby: [docs/load-balancing.md](docs/load-balancing.md).
Instance refresh and maximum instance lifetime: [docs/instance-refresh.md](docs/instance-refresh.md).
Metadata of the instances: [docs/metadata.md](docs/metadata.md).

- Ids in paths are UUIDs; anything else returns 422. `{vm_id}` is the oVirt VM id.
- Policies: `metric_name` is `cpu` or `ram`, `comparison_operator` one of `>`, `>=`, `<`, `<=`,
  `evaluation_period` and `adjustment_value` > 0, `threshold` in (0, 100].
- Groups: the `name` (up to 255 characters) is unique: `POST` or `PATCH` with a name another
  group has answers 409, and the name of a group being deleted is free once it is gone. MySQL
  and MariaDB compare names without case. `min_size <= max_size`, sizes >= 0; `desired_capacity` is clamped by the controller.
  `scaling_mode` is `metrics` or `manual`. `tags` is a map of strings (keys up to 128
  characters, values up to 256). `launch_template_version` is a number, `$Default` (when not
  given) or `$Latest`, and has to exist. `health_check_type` is `ovirt` or `lb`,
  `health_check_grace_period` 0..7200 s; `instance_maintenance_policy` is `null` or
  `{min_healthy_percentage: 0..100, max_healthy_percentage: 100..200}` (not both 100, at most 100
  apart). `max_instance_lifetime` is `null` / `0` (no limit) or 86400..31536000 s.
  `suspended_processes` is taken by `POST` only, later suspend-processes and resume-processes
  change it. `PATCH`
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
a user `[AUTH] auth-plugin` does not allow 403. `/healthz` is open, and so is `/metrics` unless
`[API] metrics-token` is set.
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
| `force` | the VM is deleted right away: no termination notice, no drain, no lifecycle hooks; `EC2_INSTANCE_TERMINATE` still comes | the whole path: termination notice, drain of the load balancer members, terminating hooks, then deletion |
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
