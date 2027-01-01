import asyncio
import logging
import math
import os
import socket
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone

from ovirt_autoscaling import __version__, config, lifecycle, telemetry
from ovirt_autoscaling.affinity import AffinityError, GroupAffinity, with_group_affinity
from ovirt_autoscaling.controller import policy
from ovirt_autoscaling.controller.balancing import Balancer, RegistrationPending
from ovirt_autoscaling.db import lb_crud, refresh_crud
from ovirt_autoscaling.db import lifecycle_crud as lc
from ovirt_autoscaling.db.crud import (
    acquire_lease,
    cancel_instance_drain,
    cancel_instance_launch,
    count_instances_created_since,
    create_instance,
    create_or_update_autoscaling_timer,
    delete_instance,
    finalize_autoscaling_group_deletion,
    get_autoscaling_group,
    get_autoscaling_timer,
    get_cluster_configuration_profile,
    get_immediate_terminations,
    get_instance,
    get_instances_by_group,
    get_launch_template_version,
    get_scaling_rules_by_autoscaling_group,
    get_stuck_instances,
    get_unprovisioned_instances,
    list_autoscaling_groups,
    list_instances,
    mark_instance_draining,
    mark_instance_gone,
    mark_instance_in_service,
    release_lease,
    request_instance_termination,
    resolve_launch_template_version,
    set_instance_status,
    set_lifecycle_state,
    set_placement_reason,
    terminate_replaced_first,
    update_autoscaling_group,
    update_instance,
)
from ovirt_autoscaling.db.database import get_db
from ovirt_autoscaling.launch import LaunchSpec, build_initialization, instance_tags, uses_vm_id
from ovirt_autoscaling.lb import ProviderClient, ProviderError
from ovirt_autoscaling.metrics.service import MetricsAnalyzer
from ovirt_autoscaling.networks import GroupNetworks, NetworkError, networks_current, with_group_profiles
from ovirt_autoscaling.events import Notifier
from ovirt_autoscaling.notifications import Dispatcher, Target, messages
from ovirt_autoscaling.ovirt import (
    AFFINITY_FILTER,
    NO_HOSTS,
    NoSuitableHost,
    OVirtClient,
    OwnDisks,
    VmNotFound,
    is_outage,
    new_instance_name,
    vm_status,
)

logger = logging.getLogger(__name__)

FAILED = "failed"
TERMINATING = "terminating"

LEASE_NAME = "controller"

# Removal requested via API (Instance.termination_requested)
DRAIN = "drain"          # delete gracefully: notice, load balancer drain, terminating hooks
IMMEDIATE = "immediate"  # delete right away


# A launch goes on after so many outages of the engine; the next error fails it
MAX_LAUNCH_OUTAGES = 5

# A VM seen in one of these states on two health checks in a row is unhealthy
BAD_VM_STATUSES = ("down", "paused", "suspended", "not_responding")
# The engine does not reach the host of the VM: the VM may be running, so it gets
# [CONTROLLER] unknown-vm-timeout to come back
UNKNOWN = "unknown"


def detached_disks_message(disks: list[tuple[str, str]]) -> str | None:
    """The status message of a terminate activity whose VM left disks in oVirt"""
    if not disks:
        return None
    return "Disks the VM was not created with were detached and kept in oVirt: " + \
        ", ".join(f"{name} ({disk_id})" for disk_id, name in disks)


def _status(inst) -> str:
    return (inst.status or "").lower()


def replaced_for_health(inst) -> bool:
    """Its replacement is that of an unhealthy instance, not one of an instance refresh or the maximum lifetime"""
    return inst.health_status == lifecycle.UNHEALTHY and inst.rebalance_recommended_at is None


def gives_room(old, reason: str) -> bool:
    """
    May a VM that no host is suitable for (`reason`, the answer of the engine) start once the
    instance `old` has left? Under a hard affinity rule yes. When the hosts are full a healthy
    instance is not given up for that chance, an unhealthy one is; without a host nothing helps.
    """
    return AFFINITY_FILTER in reason or (old.health_status == lifecycle.UNHEALTHY and NO_HOSTS not in reason)


def unhealthy_event(group, name: str, reason: str | None) -> str:
    """The oVirt event of an instance marked unhealthy"""
    if lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY) is None:
        return f"Instance {name} is unhealthy and is replaced: {reason}"
    return f"Instance {name} is unhealthy, not replaced while {lifecycle.REPLACE_UNHEALTHY} is suspended: {reason}"


@dataclass
class GroupState:
    """
    Instances of a group split by lifecycle state. Instances in standby or being detached
    neither serve nor drain; replacements being launched do not serve until they take the
    place of the instance they replace.
    """
    instances: list
    in_flight: int = 0   # creations scheduled whose DB row does not exist yet
    replacing: int = 0   # replacement creations whose DB row does not exist yet
    # ids of the deleted VMs whose instance stays until their disks are deleted too
    gone: frozenset[str] = frozenset()

    @property
    def failed(self) -> list:
        return [i for i in self.instances if _status(i) == FAILED and i.replacement_of is None]

    @property
    def draining(self) -> list:
        return [i for i in self.instances if _status(i) == TERMINATING]

    @property
    def serving(self) -> list:
        return [i for i in self.instances if _status(i) not in lifecycle.NOT_SERVING and i.replacement_of is None]

    @property
    def replacements(self) -> list:
        return [i for i in self.instances if _status(i) not in lifecycle.NOT_SERVING and i.replacement_of is not None]

    @property
    def launching(self) -> list:
        """The instances that have not been in service yet, replacements included"""
        return [i for i in (*self.serving, *self.replacements)
                if not i.provisioned and i.lifecycle_state in lifecycle.LAUNCH_STATES]

    @property
    def waiting(self) -> list:
        """The instances being launched no host is suitable for now, replacements included"""
        return [i for i in self.launching if i.placement_reason]

    @property
    def provisioned(self) -> list:
        """The instances in service"""
        return [i for i in self.serving if i.provisioned and i.lifecycle_state == lifecycle.IN_SERVICE]

    @property
    def serving_count(self) -> int:
        return len(self.serving) + self.in_flight

    @property
    def pending_count(self) -> int:
        return self.serving_count - len(self.provisioned)

    @property
    def occupying_count(self) -> int:
        """VMs that use the resources of the cluster profile"""
        return len([i for i in self.instances if _status(i) != FAILED and str(i.instance_id) not in self.gone]) \
            + self.in_flight + self.replacing


@dataclass(frozen=True)
class GroupInfo:
    """Plain copy of the group fields background tasks need (no ORM objects across sessions)"""
    id: str
    name: str
    naming_template: str
    # The launch template version new VMs are created with (resumed ones: the one they were created with)
    launch: LaunchSpec | None = None
    tags: dict = field(default_factory=dict)
    protect_new: bool = False
    # Why instances are launched (scaling activity)
    cause: str | None = None

    @classmethod
    def of(cls, group, launch: LaunchSpec | None = None) -> "GroupInfo":
        tags = instance_tags(launch.tags if launch else None, group.tags)
        return cls(str(group.id), group.name, group.naming_template, launch, tags,
                   bool(getattr(group, "new_instances_protected_from_scale_in", False)))


class ScalingController:
    def __init__(self):
        self.interval = config.SCALING_CONTROLLER_INTERVAL
        self.start_retries = config.SCALING_VM_START_RETRIES
        self.start_delay = config.SCALING_VM_START_DELAY
        self.down_cooldown_factor = config.SCALING_DOWN_COOLDOWN_FACTOR
        self.soft_scale_down_divisor = config.SOFT_SCALE_DOWN_DIVISOR
        self.critical_threshold_multiplier = config.CRITICAL_THRESHOLD_MULTIPLIER
        self.scale_up_rate_limit_count = config.SCALE_UP_RATE_LIMIT_COUNT
        self.scale_up_rate_limit_window_minutes = config.SCALE_UP_RATE_LIMIT_WINDOW

        self.ovirt = OVirtClient()
        self.metrics = MetricsAnalyzer()
        self.notifier = Notifier(self.ovirt, origin="Scaling Controller")
        # lifecycle hook messages and group notifications
        self.dispatcher = Dispatcher()
        # the clock of termination notices, lifecycle actions and activities (tests move it)
        self.clock = lambda: datetime.now(timezone.utc)
        self._terminate_errors: set[str] = set()                   # TERMINATE_ERROR sent once per VM
        self._detached: dict[str, list] = {}                       # VM -> [(disk id, name)] detached, not yet reported
        # deleted VMs whose instance stays until their disks are deleted too -> why they were deleted
        self._vm_gone: dict[str, str] = {}

        # members of the instances in the load balancer pools of ovirt-provider-ovn
        self.lb = Balancer(ProviderClient.from_config(), ovirt=lambda: self.ovirt, clock=lambda: self.clock())
        self.register_retry_delay = 10                             # s between registration attempts
        # a launch waits so long for an engine that does not answer (a restart), asking so often (s)
        self.engine_outage_timeout = 600
        self.engine_outage_delay = 10
        self._bring_ups: dict[str, asyncio.Task] = {}              # VM id -> the task that brings it up
        # the vNIC profiles of the groups and the security groups of their ports
        self.networks = GroupNetworks(ovirt=lambda: self.ovirt, provider=lambda: self.lb.client)
        self._group_profiles: dict[str, dict] = {}                 # group id -> NIC -> vNIC profile id it launches with
        # the affinity groups of the groups
        self.affinity = GroupAffinity(ovirt=lambda: self.ovirt)
        self._placements: dict[tuple, tuple] = {}                  # version -> (its cluster id, its affinity groups)
        # a VM no host is suitable for is started again after so long (s), twice as long every time
        self.placement_retry_delay = 30
        self.placement_retry_max = 600
        self._placement_seen: dict[str, tuple] = {}                # group id -> what may give its waiting VMs a host
        self._placement_events: dict[str, asyncio.Event] = {}      # group id -> set when that has changed
        self._replacing: dict[str, str] = {}                       # replaced VM id -> group id, row not written yet
        self._vm_bad: dict[str, int] = {}                          # VM id -> failed health checks in a row
        self._vm_unknown: dict[str, datetime] = {}                 # VM id -> 'unknown' on every health check since
        self._vm_good: dict[str, int] = {}                         # unhealthy VM id -> good checks in a row
        self._health_checked: dict[str, datetime] = {}             # group id -> last health check
        self._held: set[str] = set()                               # ids of groups with ReplaceUnhealthy suspended

        self._creating: defaultdict[str, int] = defaultdict(int)  # group id -> creations without DB row yet
        self._deleting: set[str] = set()                           # oVirt ids being deleted
        self._launch: dict[str, LaunchSpec | None] = {}            # group id -> version of its last evaluation
        self._tasks: set[asyncio.Task] = set()                  # background tasks (kept referenced)
        self._keyed_tasks: dict[str, asyncio.Task] = {}            # at most one running task per key
        self._critical: set[asyncio.Future] = set()                # "VM created -> DB row written" sections
        self._main_task: asyncio.Task | None = None

        # Leader lease: who holds it is decided on the DB clock; this instance trusts its lease
        # until lease_ttl after the start of the last successful renewal (local monotonic clock)
        self.holder = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self.lease_ttl = config.LEADER_LEASE_TTL or 3 * self.interval
        self._lease_until: float = 0.0
        self.is_leader = False

        self.started_at = time.time()
        self.last_loop_at: float | None = None
        # What GET /metrics shows of the groups (the active controller only), by group id
        self.group_stats: dict[str, dict] = {}                     # sizes and instances at the last evaluation
        self.policy_stats: dict[str, list] = {}                    # RuleEval of the last evaluation of the rules
        self.refresh_stats: dict[str, tuple[str, int]] = {}        # active instance refresh: status, percentage

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self):
        loop = asyncio.get_running_loop()
        loop.set_default_executor(
            ThreadPoolExecutor(max_workers=config.THREAD_POOL_SIZE, thread_name_prefix="sdk")
        )
        missing = config.missing_required()
        if missing:
            logger.error(f"[controller] Missing required configuration: {', '.join(missing)}")
        self._main_task = asyncio.create_task(self.run(), name="scaling-controller")

    async def stop(self):
        if self._main_task is not None:
            self._main_task.cancel()
            await asyncio.gather(self._main_task, return_exceptions=True)
        if self._critical:
            # Let VMs that are being created get their DB row, otherwise they would leak
            await asyncio.wait(list(self._critical), timeout=30)
        await self._cancel_background_work()
        await self.notifier.drain()
        await self.dispatcher.drain()
        await self.dispatcher.close()
        await self.metrics.close()
        await self.lb.close()
        await self._release_leadership()
        await asyncio.to_thread(self.ovirt.close)
        logger.info("[controller] Stopped")

    async def _cancel_background_work(self):
        """Cancel evaluations, deletions and VM bring-ups (resumed by the next leader)"""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _spawn(self, coro, name: str) -> asyncio.Task:
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._on_task_done)
        return task

    def _on_task_done(self, task: asyncio.Task):
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            exc = task.exception()
            logger.error(f"[controller] Task {task.get_name()} failed: {exc!r}", exc_info=exc)

    def _spawn_once(self, key: str, factory) -> bool:
        """Start factory() unless the task with this key is still running"""
        running = self._keyed_tasks.get(key)
        if running is not None and not running.done():
            return False
        task = self._spawn(factory(), key)
        self._keyed_tasks[key] = task
        task.add_done_callback(lambda t: self._keyed_tasks.pop(key, None) if self._keyed_tasks.get(key) is t else None)
        return True

    # ------------------------------------------------------------------
    # Leader election: one active controller per database
    # ------------------------------------------------------------------

    async def _ensure_leader(self) -> bool:
        """
        Take or renew the leader lease (every cycle, well within lease_ttl). A leader that cannot
        renew keeps acting while its own lease surely lasts; once the lease is lost, or taken
        over, it stops acting on VMs and cancels its work in progress: the new leader resumes it.
        """
        started = time.monotonic()
        try:
            async with get_db() as db:
                acquired = await acquire_lease(db, LEASE_NAME, self.holder, self.lease_ttl)
        except Exception as e:
            if self.is_leader and time.monotonic() < self._lease_until:
                logger.error(f"[leader] Could not renew the controller lease, still active: {e}")
                return True
            if self.is_leader:
                logger.error(f"[leader] Could not renew the controller lease, it has expired: {e}")
                await self._step_down()
            raise

        if acquired:
            self._lease_until = started + self.lease_ttl
            if not self.is_leader:
                logger.info("[leader] Acquired the controller lease, this instance is active")
                # what it saw when it was active before says nothing about the time in between
                self._vm_bad.clear()
                self._vm_unknown.clear()
                self._vm_good.clear()
            self.is_leader = True
            return True

        if self.is_leader:
            logger.warning("[leader] The controller lease was taken over by another controller")
            await self._step_down()
        elif self.last_loop_at is None:
            logger.warning("[leader] Another controller holds the lease, staying on standby")
        return False

    async def _step_down(self):
        """Stop acting on VMs: the new leader resumes the work in progress"""
        self.is_leader = False
        self._lease_until = 0.0
        logger.warning("[leader] Cancelling work in progress, staying on standby")
        await self._cancel_background_work()
        # the new leader reports the groups from now on
        self._forget_stats(set())

    async def _release_leadership(self):
        """On a clean stop: let a standby controller take over right away"""
        if not self.is_leader:
            return
        self.is_leader = False
        self._lease_until = 0.0
        try:
            async with get_db() as db:
                await release_lease(db, LEASE_NAME, self.holder)
        except Exception as e:
            logger.warning(f"[leader] Could not release the controller lease, it expires by itself: {e}")

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def run(self):
        """Main controller loop: schedules work, never waits for VM operations itself"""
        loop = asyncio.get_running_loop()
        next_cleanup = loop.time() + config.ORPHAN_CLEANUP_INTERVAL
        next_watchdog = loop.time() + config.WATCHDOG_INTERVAL
        recovered = False

        while True:
            try:
                if await self._ensure_leader():
                    if not recovered:
                        await self.recover_inflight_instances()
                        await self.resend_lifecycle_messages()
                        recovered = True

                    await self._schedule_groups()
                    await self._schedule_requested_terminations()
                    self._spawn_once("lifecycle", self.process_lifecycle_actions)

                    if loop.time() >= next_cleanup:
                        self._spawn_once("cleanup:orphans", self.cleanup_orphaned_instances)
                        self._spawn_once("cleanup:networks", self.check_networks)
                        next_cleanup = loop.time() + config.ORPHAN_CLEANUP_INTERVAL

                    if loop.time() >= next_watchdog:
                        self._spawn_once("cleanup:failed", self.cleanup_failed_instances)
                        self._spawn_once("cleanup:activities", self.purge_activities)
                        next_watchdog = loop.time() + config.WATCHDOG_INTERVAL
                else:
                    recovered = False

                self.last_loop_at = time.time()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.exception(f"[run] Exception in main loop: {e}")

            await asyncio.sleep(self.interval)

    async def _schedule_groups(self):
        async with get_db() as db:
            groups = await list_autoscaling_groups(db)

        for g in groups:
            gid = str(g.id)
            if g.marked_for_deletion:
                self._spawn_once(f"delete:{gid}", lambda gid=gid: self.delete_group(gid))
            elif not self._spawn_once(f"eval:{gid}", lambda gid=gid: self.evaluate_and_scale(gid)):
                logger.debug(f"[{g.name}] Scaling task still running, skipping cycle")

        # a group being deleted is not evaluated any more; its counters stay until it is gone
        self._forget_stats({str(g.id) for g in groups if not g.marked_for_deletion})
        telemetry.keep_groups({g.name for g in groups})

    # ------------------------------------------------------------------
    # Group evaluation
    # ------------------------------------------------------------------

    @staticmethod
    async def _end_read(db):
        """
        End the read transaction: the session gives its connection back to the pool
        instead of holding it while we wait for oVirt or the metrics source
        (objects stay loaded, expire_on_commit=False).
        """
        await db.commit()

    async def _state(self, db, group) -> GroupState:
        """
        Re-reads the group row together with its instances (one statement), so desired_capacity
        matches the instance states even when the API changes both at once
        """
        fresh = await get_autoscaling_group(db, group.id, with_instances=True)
        await self._end_read(db)
        if fresh is None:
            raise RuntimeError("the group was deleted")
        instances = sorted(fresh.instances, key=lambda i: i.created_at)
        gid = str(group.id)
        return GroupState(instances, self._creating.get(gid, 0),
                          sum(1 for g in self._replacing.values() if g == gid), frozenset(self._vm_gone))

    async def _set_desired(self, db, group, desired: int):
        await update_autoscaling_group(db, group.id, {"desired_capacity": desired})
        # it reads the row again after its commit: on SQLite that transaction would lock out the
        # other sessions of this evaluation
        await self._end_read(db)
        group.desired_capacity = desired

    async def evaluate_and_scale(self, group_id: str):
        async with get_db() as db:
            group = await get_autoscaling_group(db, group_id)
            if group is None or group.marked_for_deletion:
                return
            try:
                await self._evaluate(db, group)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                telemetry.FAILURES.inc(group=group.name, operation=telemetry.EVALUATE)
                logger.exception(f"[{group.name}] Exception in evaluate_and_scale: {e}")

    async def _evaluate(self, db, group):
        """
        One reconciliation cycle:
          1. keep desired_capacity inside min/max and the cluster profile
          2. when more capacity is needed, cancel drains in progress first
          3. delete drained instances that have become idle
          4. the members of the load balancer pools, standby and detaching instances
          5. health checks; unhealthy instances are replaced (instance maintenance policy)
          6. the active instance refresh, or the instances past their maximum lifetime, are replaced
          7. create / drain instances so that serving instances == desired_capacity
          8. evaluate scaling rules (they change desired_capacity), in the 'metrics' mode only;
             no scale in while an instance refresh is active
        """
        logger.info(f"[{group.name}] Starting evaluate_and_scale")

        state = await self._state(db, group)
        if group.marked_for_deletion:
            return
        profile = await get_cluster_configuration_profile(db, group.cluster_configuration_profile_id)
        version = await resolve_launch_template_version(db, group.launch_template_id, group.launch_template_version)
        launch = LaunchSpec.of(version) if version is not None else None
        await self._end_read(db)
        launch = await self._group_networks(group, state, launch)
        launch = await self._group_affinity(group, state, launch)
        self._launch[str(group.id)] = launch
        profile_limit = None
        if launch is None:
            logger.error(f"[{group.name}] Launch template version {group.launch_template_version} "
                         f"of {group.launch_template_id} not found: no instances can be created")
        elif profile:
            vm_cpu, vm_ram_gb = await self._vm_size(launch)
            profile_limit = policy.profile_instance_limit(profile.cpu_max, profile.ram_max, vm_cpu, vm_ram_gb)
        capacity_limit = group.max_size if profile_limit is None else min(group.max_size, profile_limit)

        desired = policy.clamp_desired(group.desired_capacity, group.min_size, group.max_size, profile_limit)
        if desired != group.desired_capacity:
            logger.info(f"[{group.name}] Adjusted desired_capacity: {group.desired_capacity} -> {desired}")
            self.notifier.send_info(f"[{group.name}] Adjusted desired_capacity -> {desired}")
            await self._set_desired(db, group, desired)

        if state.serving_count < group.desired_capacity and state.draining:
            if await self._undrain(db, group, state.draining, group.desired_capacity - state.serving_count):
                state = await self._state(db, group)

        await self._reap_drained(group, state.draining)

        if await self._balance(group, state):
            state = await self._state(db, group)
        if await self._check_health(group, state):
            state = await self._state(db, group)
        if await self._replace_unhealthy(db, group, state, profile_limit):
            state = await self._state(db, group)
        if await self._make_way(db, group, state):
            state = await self._state(db, group)
        if await self._refresh(db, group, state, profile_limit):
            state = await self._state(db, group)
        if await self._replace_expired(db, group, state, profile_limit):
            state = await self._state(db, group)

        if await self._cancel_outdated_waiting(group, state):
            state = await self._state(db, group)
        await self._wake_waiting(group, state)
        self._record_stats(group, state, capacity_limit)
        logger.info(
            f"[{group.name}] Instances: serving={state.serving_count} "
            f"(provisioned={len(state.provisioned)}, pending={state.pending_count}), "
            f"draining={len(state.draining)}, failed={len(state.failed)}, desired={group.desired_capacity}"
        )

        if state.serving_count < group.desired_capacity:
            gap = group.desired_capacity - state.serving_count
            failed_count = len(state.failed)
            manual = not policy.rules_apply(group.scaling_mode)
            plan = policy.plan_scale_out(gap, failed_count, group.min_size, state.serving_count, group.desired_capacity,
                                         keep_desired=manual)

            if plan.create:
                if manual:
                    logger.info(f"[{group.name}] Reconcile: gap={gap} (manual mode), creating instances")
                elif gap <= failed_count:
                    logger.warning(
                        f"[{group.name}] Reconcile: gap={gap} caused by {failed_count} failed instance(s), "
                        f"desired already at min_size={group.min_size}. Creating replacement."
                    )
                    self.notifier.send_warning(
                        f"[{group.name}] {failed_count} instance(s) failed provisioning. "
                        f"Creating replacement (group is at min_size)."
                    )
                else:
                    logger.info(f"[{group.name}] Reconcile: genuine gap={plan.create}, creating instances")
                await self._create_instances(group, plan.create, state, profile_limit)
                return

            logger.warning(
                f"[{group.name}] Reconcile: gap={gap} caused by {failed_count} failed instance(s). "
                f"Adjusting desired_capacity: {group.desired_capacity} -> {plan.new_desired}"
            )
            await self._set_desired(db, group, plan.new_desired)
            self.notifier.send_warning(
                f"[{group.name}] {failed_count} instance(s) failed provisioning. "
                f"Desired capacity adjusted to {plan.new_desired}. "
                f"Will scale up again if load demands it."
            )
            # fall through to scaling rules

        elif state.serving_count > group.desired_capacity:
            excess = state.serving_count - group.desired_capacity
            logger.info(f"[{group.name}] Reconcile: draining {excess} instance(s) to match desired_capacity")
            await self._start_drain(db, group, state, excess, metric_name="cpu")
            return

        if not policy.rules_apply(group.scaling_mode):
            logger.debug(f"[{group.name}] Scaling mode {group.scaling_mode}: scaling rules are not evaluated")
            return
        await self._evaluate_rules(db, group, state, capacity_limit, profile_limit)

    async def _group_networks(self, group, state: GroupState, launch: LaunchSpec | None) -> LaunchSpec | None:
        """
        The vNIC profiles of the NICs the group names (networks.py) and the security groups of
        the ports of its VMs; the version with the profiles of the group, or None when they
        cannot be made (no VM is launched then)
        """
        gid = str(group.id)
        try:
            mapping = await self.networks.reconcile(group)
        except (NetworkError, ProviderError) as e:
            logger.error(f"[{group.name}] No instances can be created: {e}")
            self.notifier.send_error(f"[{group.name}] {e}", throttle_key=f"{gid}:networks")
            self._group_profiles.pop(gid, None)
            return None
        self.notifier.reset(f"{gid}:networks")
        self._group_profiles[gid] = mapping
        try:
            await self.networks.sync_ports(group, state.instances)
        except Exception as e:
            logger.warning(f"[{group.name}] Security groups of the ports not set: {e}")
        return with_group_profiles(launch, mapping)

    async def _group_affinity(self, group, state: GroupState, launch: LaunchSpec | None) -> LaunchSpec | None:
        """
        The affinity groups of the affinity setting of the group (affinity.py), its VMs in them;
        the version with them, or None when they cannot be made or do not exist (no VM is
        launched then: it would start without its rule)
        """
        if launch is None:
            return None
        gid = str(group.id)
        try:
            cluster_id, _ = await self._placement_of(launch)
            targets = await self.affinity.reconcile(group, cluster_id)
        except AffinityError as e:
            logger.error(f"[{group.name}] No instances can be created: {e}")
            self.notifier.send_error(f"[{group.name}] {e}", throttle_key=f"{gid}:affinity")
            return None
        self.notifier.reset(f"{gid}:affinity")
        try:
            await self.affinity.sync_members(group, [i for i in state.instances if str(i.instance_id) not in state.gone],
                                             cluster_id, targets, self._placement_of_instance)
            await self.affinity.remove_unused()
        except Exception as e:
            logger.warning(f"[{group.name}] The VMs of the group are not all in its affinity groups: {e}")
        return with_group_affinity(launch, targets)

    async def _placement_of(self, launch: LaunchSpec) -> tuple[str, frozenset[str]]:
        """The cluster VMs of the version are launched in, and the affinity groups the version names"""
        cluster_id = launch.cluster_id or (await self.ovirt.get_template_specs(launch.template_id))["cluster_id"]
        named = (launch.placement or {}).get("affinity_group_ids") or ()
        return str(cluster_id), frozenset(str(i) for i in named)

    async def _placement_of_instance(self, inst) -> tuple[str | None, frozenset[str]]:
        """_placement_of the version the VM was created with; no cluster when that is not known"""
        key = (str(inst.launch_template_id), inst.launch_template_version)
        if inst.launch_template_id is None:
            return None, frozenset()
        if key not in self._placements:
            async with get_db() as db:
                version = await get_launch_template_version(db, inst.launch_template_id, inst.launch_template_version)
            if version is None:
                return None, frozenset()
            self._placements[key] = await self._placement_of(LaunchSpec.of(version))  # versions never change
        return self._placements[key]

    async def _evaluate_rules(self, db, group, state: GroupState, capacity_limit: int, profile_limit: int | None):
        provisioned = state.provisioned
        if not provisioned:
            logger.info(f"[{group.name}] No provisioned instances yet, skipping scaling rules evaluation")
            self.policy_stats.pop(str(group.id), None)
            return

        rules = await get_scaling_rules_by_autoscaling_group(db, group.id)
        await self._end_read(db)
        if not rules:
            logger.debug(f"[{group.name}] No scaling rules")
            self.policy_stats.pop(str(group.id), None)
            return

        now = datetime.now(timezone.utc)
        names = await self._vm_names(provisioned, group.naming_template)
        evals = await self.metrics.analyze(group.name, rules, provisioned, names, now)
        self.policy_stats[str(group.id)] = evals
        signals = policy.classify(evals, group.soft_scale_down_enabled, self.soft_scale_down_divisor)

        if signals.up:
            await self._rules_scale_up(db, group, state, signals.up, capacity_limit, profile_limit, now)
            return

        if signals.no_data:
            logger.warning(
                f"[{group.name}] No data for rule(s) "
                f"{', '.join(ev.rule.metric_name for ev in signals.no_data)}: scale-down is not evaluated"
            )
            return

        decision = policy.scale_down_decision(signals)
        if decision is None:
            logger.info(f"[{group.name}] Completed evaluate_and_scale - no scaling action taken")
            return

        await self._rules_scale_down(db, group, state, decision, now, rules)

    async def _rules_scale_up(self, db, group, state: GroupState, up_evals, capacity_limit: int,
                              profile_limit: int | None, now: datetime):
        if state.waiting:
            # one more VM would only wait as well
            logger.info(f"[{group.name}] SCALE-UP postponed: {len(state.waiting)} instance(s) wait for a suitable host")
            return
        ctx = policy.ScaleUpContext(
            capacity_limit=capacity_limit,
            current_count=state.serving_count,
            provisioned_count=len(state.provisioned),
            recent_scale_ups=await count_instances_created_since(
                db, group.id, self.scale_up_rate_limit_window_minutes
            ),
            rate_limit_count=self.scale_up_rate_limit_count,
            rate_limit_window=self.scale_up_rate_limit_window_minutes,
            critical_multiplier=self.critical_threshold_multiplier,
        )
        await self._end_read(db)

        approved = []
        for ev in up_evals:
            logger.info(
                f"[{group.name}] SCALE-UP triggered by {ev.rule.metric_name}: "
                f"value={ev.value:.1f} {ev.rule.comparison_operator} threshold={ev.rule.threshold}"
            )
            mature = sum(
                1 for inst in state.provisioned
                if policy.is_mature(inst.provisioned_at, now, ev.rule.evaluation_period,
                                    self.metrics.maturity_buffer_minutes)
            )
            fresh = len(state.provisioned) - mature
            should_scale, reason = policy.should_scale_up(ctx, ev.value, ev.threshold, mature, fresh)
            if should_scale:
                logger.info(f"[{group.name}] SCALE-UP approved for {ev.rule.metric_name}: {reason}")
                approved.append(ev)
            else:
                logger.info(f"[{group.name}] SCALE-UP postponed for {ev.rule.metric_name}: {reason}")

        base = max(group.desired_capacity, state.serving_count)
        if not approved or base >= capacity_limit:
            if base >= capacity_limit:
                self.notifier.send_warning(
                    f"[{group.name}] Cannot scale up (limit reached: {capacity_limit} instances)",
                    throttle_key=f"{group.id}:limit"
                )
            return

        amount = max(ev.rule.adjustment_value for ev in approved)
        new_desired = min(base + amount, capacity_limit)
        cooldown = timedelta(minutes=max(ev.rule.evaluation_period for ev in approved) * self.down_cooldown_factor)

        logger.info(f"[{group.name}] EXECUTING SCALE-UP: desired_capacity {group.desired_capacity} -> {new_desired}")
        await self._set_desired(db, group, new_desired)
        await create_or_update_autoscaling_timer(db, group.id, {"not_before_down": now + cooldown})
        telemetry.ACTIONS.inc(group=group.name, action="scale_up")
        self.notifier.reset(f"{group.id}:limit")

        state = await self._state(db, group)
        needed = new_desired - state.serving_count
        if needed > 0 and state.draining:
            if await self._undrain(db, group, state.draining, needed):
                state = await self._state(db, group)
                needed = new_desired - state.serving_count
        if needed > 0:
            await self._create_instances(group, needed, state, profile_limit)

    async def _rules_scale_down(self, db, group, state: GroupState, decision: policy.DownDecision, now: datetime,
                                rules=()):
        label = f"{decision.kind.upper()} SCALE-DOWN"
        logger.info(
            f"[{group.name}] {label} triggered by "
            f"{', '.join(f'{ev.rule.metric_name}={ev.value:.1f}' for ev in decision.evals)}"
        )

        if state.serving_count <= group.min_size:
            logger.info(f"[{group.name}] {label} blocked: at min_size={group.min_size}")
            return

        refreshing = await refresh_crud.active_refresh(db, group.id) is not None
        await self._end_read(db)
        if refreshing:
            logger.info(f"[{group.name}] {label} paused: an instance refresh is in progress")
            return

        # one that waits for a host may wait forever; it is the first to go
        provisioning = state.pending_count - sum(1 for i in state.waiting if i.replacement_of is None)
        if provisioning > 0:
            logger.info(f"[{group.name}] {label} blocked: {provisioning} instances still provisioning")
            return

        cooldown = timedelta(minutes=decision.evaluation_period * self.down_cooldown_factor)
        timer = await get_autoscaling_timer(db, group.id)
        await self._end_read(db)
        latest_provisioned_at = max(
            (policy.ensure_aware(i.provisioned_at) for i in state.provisioned if i.provisioned_at),
            default=None
        )
        not_before = policy.scale_down_not_before(
            timer.not_before_down if timer else None, latest_provisioned_at, cooldown
        )
        if now < not_before:
            logger.info(
                f"[{group.name}] {label} postponed: cooldown remaining {(not_before - now).total_seconds():.0f}s"
            )
            return

        amount = min(decision.amount, state.serving_count - group.min_size)
        logger.info(f"[{group.name}] EXECUTING {label} by {amount}")
        drained = await self._start_drain(db, group, state, amount, decision.metric_name)
        if drained:
            await self._set_desired(db, group, max(group.min_size, group.desired_capacity - drained))
            await create_or_update_autoscaling_timer(db, group.id, {"not_before_down": now + cooldown})
            telemetry.ACTIONS.inc(group=group.name, action="scale_down")

    # ------------------------------------------------------------------
    # Load balancers, standby, health and replacement
    # ------------------------------------------------------------------

    async def _balance(self, group, state: GroupState) -> bool:
        """
        The load balancer members of the group; instances entering standby or being detached
        drain and leave their pools, then are in standby / leave the group; instances that left
        standby are registered again, then in service. True when an instance changed its state.
        """
        try:
            await self.lb.reconcile(group.id, group.name)
        except Exception as e:
            logger.error(f"[{group.name}] Reconciliation of the load balancer members failed: {e}")
        changed = False
        for inst in state.instances:
            iid = str(inst.instance_id)
            if inst.lifecycle_state in (lifecycle.ENTERING_STANDBY, lifecycle.DETACHING):
                try:
                    if not (await self.lb.drain(group.id, iid) and await self.lb.deregister(group.id, iid)):
                        continue
                except Exception as e:
                    logger.warning(f"[{group.name}] Could not take VM {iid} out of its load balancer pools: {e}")
                    continue
                name = await self._vm_name(inst, group.naming_template)
                async with get_db() as db:
                    if inst.lifecycle_state == lifecycle.ENTERING_STANDBY:
                        done = await lb_crud.finish_entering_standby(db, iid, self.clock())
                        what = "is in standby"
                    else:
                        done = await lb_crud.finish_detach(db, iid, self.clock())
                        what = "is detached from the group"
                if done:
                    logger.info(f"[{group.name}:{name}] Out of the load balancer pools, the instance {what}")
                    changed = True
            elif (inst.lifecycle_state == lifecycle.PENDING and inst.provisioned
                  and _status(inst) not in lifecycle.NOT_SERVING):
                # left standby: in service again once registered
                self._spawn_enter_service(group, iid, await self._vm_name(inst, group.naming_template))
        return changed

    async def _check_health(self, group, state: GroupState) -> bool:
        """
        Every [CONTROLLER] health-check-interval, instances in service past the grace period of
        the group: a VM down, paused, ... on two checks in a row is unhealthy, one 'unknown' on
        all checks of [CONTROLLER] unknown-vm-timeout; with the 'lb' health check also a member
        the pool's health monitor reports in ERROR.

        While ReplaceUnhealthy is suspended, an instance a health check marked is healthy again
        after two good checks in a row. The first cycle after the resumption checks at once, so
        that one that works by now is not replaced for what was wrong before. With HealthCheck
        suspended nothing is checked. True when the health of an instance changed.
        """
        gid = str(group.id)
        now = self.clock()
        held = lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY) is not None
        resumed = not held and gid in self._held
        (self._held.add if held else self._held.discard)(gid)
        if lifecycle.suspension(group, lifecycle.HEALTH_CHECK) is not None:
            self._health_checked.pop(gid, None)
            self._forget_checks(state.instances)
            return False
        last = self._health_checked.get(gid)
        if not resumed and last is not None and (now - last).total_seconds() < config.HEALTH_CHECK_INTERVAL:
            return False
        self._health_checked[gid] = now
        grace = timedelta(seconds=group.health_check_grace_period or 0)
        replaced = self._replacing_ids(gid, state)

        def may_recover(inst) -> bool:
            iid = str(inst.instance_id)
            return ((held or resumed or iid in self._vm_good) and iid not in replaced and iid not in self._deleting
                    and inst.health_status_source == lifecycle.SOURCE_HEALTH_CHECK)

        candidates = [i for i in state.provisioned if (i.health_status != lifecycle.UNHEALTHY or may_recover(i))
                      and (i.provisioned_at is None or policy.ensure_aware(i.provisioned_at) + grace <= now)]
        checked = {str(i.instance_id) for i in candidates}
        self._forget_checks([i for i in state.instances if str(i.instance_id) not in checked])
        if not candidates:
            return False

        errors: dict[str, list[str]] = {}
        members_known = True
        if group.health_check_type == lifecycle.HEALTH_CHECK_LB:
            try:
                await self.lb.check_monitors(gid, group.name)
                errors = await self.lb.member_errors(gid)
            except Exception as e:
                members_known = False
                logger.warning(f"[{group.name}] Could not read the load balancer health of the members: {e}")
        vms = await asyncio.gather(*(self.ovirt.get_vm(str(i.instance_id)) for i in candidates),
                                   return_exceptions=True)
        changed = False
        for inst, vm in zip(candidates, vms):
            iid = str(inst.instance_id)
            if inst.health_status == lifecycle.UNHEALTHY:
                good = (vm is not None and not isinstance(vm, BaseException) and members_known and iid not in errors
                        and vm_status(vm) not in (*BAD_VM_STATUSES, UNKNOWN))
                changed = await self._recover(group, inst, good) or changed
                continue
            if isinstance(vm, BaseException) or vm is None:
                # no answer; a VM that is gone is removed by the cleanup. An engine that has just
                # restarted does not know the VMs of its hosts yet: they get the full time again
                self._vm_unknown.pop(iid, None)
                continue
            reason = None
            status = vm_status(vm)
            if status in BAD_VM_STATUSES:
                self._vm_bad[iid] = self._vm_bad.get(iid, 0) + 1
                if self._vm_bad[iid] >= 2:
                    reason = f"The VM is {status}"
            else:
                self._vm_bad.pop(iid, None)
            if status != UNKNOWN:
                if self._vm_unknown.pop(iid, None):
                    logger.info(f"[{group.name}] The engine sees VM {iid} again: {status}")
            elif iid not in self._vm_unknown:
                self._vm_unknown[iid] = now
                logger.warning(f"[{group.name}] The status of VM {iid} is unknown, the engine does not reach its "
                               f"host; it is replaced if that lasts {config.UNKNOWN_VM_TIMEOUT}s")
            else:
                lasted = int((now - self._vm_unknown[iid]).total_seconds())
                if lasted >= config.UNKNOWN_VM_TIMEOUT:
                    reason = f"The status of the VM has been unknown for {lasted}s"
            if reason is None and iid in errors:
                reason = f"The health monitor of load balancer pool {', '.join(errors[iid])} reports an error"
            if reason is None:
                continue
            async with get_db() as db:
                if not await lb_crud.mark_unhealthy(db, iid, reason):
                    continue
            self._vm_bad.pop(iid, None)
            self._vm_unknown.pop(iid, None)
            name = await self._vm_name(inst, group.naming_template)
            logger.warning(f"[{group.name}:{name}] The instance is unhealthy: {reason}")
            self.notifier.send_warning(f"[{group.name}] {unhealthy_event(group, name, reason)}", vm_id=iid)
            changed = True
        return changed

    def _forget_checks(self, instances):
        for inst in instances:
            for checks in (self._vm_bad, self._vm_unknown, self._vm_good):
                checks.pop(str(inst.instance_id), None)

    async def _recover(self, group, inst, good: bool) -> bool:
        """A check of an unhealthy instance: two good ones in a row take its mark back. True when they did."""
        iid = str(inst.instance_id)
        if not good:
            self._vm_good.pop(iid, None)
            return False
        self._vm_good[iid] = self._vm_good.get(iid, 0) + 1
        if self._vm_good[iid] < 2:
            return False
        async with get_db() as db:
            if not await lb_crud.mark_healthy(db, iid):
                return False
        self._vm_good.pop(iid, None)
        name = await self._vm_name(inst, group.naming_template)
        logger.info(f"[{group.name}:{name}] The instance is healthy again (was: {inst.health_status_reason})")
        self.notifier.send_info(f"[{group.name}] Instance {name} is healthy again, it is not replaced", vm_id=iid)
        return True

    async def _hold_replacements(self, group, state: GroupState, suspended: dict) -> bool:
        """
        ReplaceUnhealthy is suspended: no replacement starts. One that has started goes on,
        except one that waits for a host: its VM has never run, and it would only get a host
        once the unhealthy instance leaves. True when one was cancelled.
        """
        unhealthy = [i for i in state.provisioned if i.health_status == lifecycle.UNHEALTHY]
        key = f"{group.id}:replace-suspended"
        if not unhealthy:
            self.notifier.reset(key)
            return False
        why = f" ({suspended['reason']})" if suspended.get("reason") else ""
        logger.warning(f"[{group.name}] {len(unhealthy)} unhealthy instance(s) are not replaced: "
                       f"{lifecycle.REPLACE_UNHEALTHY} is suspended{why}")
        self.notifier.send_warning(f"[{group.name}] {len(unhealthy)} unhealthy instance(s) are not replaced: "
                                   f"{lifecycle.REPLACE_UNHEALTHY} is suspended{why}", throttle_key=key)
        kept = {str(i.instance_id) for i in unhealthy if replaced_for_health(i)}
        waiting = [i for i in state.waiting if str(i.replacement_of) in kept]
        return bool(waiting) and await self._cancel_launches(
            group, waiting, f"{lifecycle.REPLACE_UNHEALTHY} is suspended, and no host is suitable for the "
                            f"replacement") > 0

    async def _replace_unhealthy(self, db, group, state: GroupState, profile_limit: int | None) -> bool:
        """
        Unhealthy instances in service are replaced by the instance maintenance policy of the
        group: a replacement launched first (replacement_of; the instance leaves once the
        replacement is in service), or the instance terminated first (the gap is filled by the
        reconciliation). Not while ReplaceUnhealthy is suspended, nor one whose checks are good
        again after that (_check_health). True when something was started.
        """
        # asked again: the cycle may have read the group seconds ago
        await db.refresh(group, attribute_names=["suspended_processes"])
        await self._end_read(db)
        suspended = lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY)
        if suspended is not None:
            return await self._hold_replacements(group, state, suspended)
        gid = str(group.id)
        self.notifier.reset(f"{gid}:replace-suspended")
        unhealthy = [i for i in state.provisioned if i.health_status == lifecycle.UNHEALTHY]
        if not unhealthy:
            return False
        replaced = self._replacing_ids(gid, state)
        todo = [i for i in unhealthy if str(i.instance_id) not in replaced | self._deleting | self._vm_good.keys()]
        if not todo:
            return False
        by_id = {str(i.instance_id): i for i in todo}
        # an instance that waits for a host takes the one an unhealthy instance leaves: a
        # replacement launched first would only wait too
        waits = [i for i in state.waiting if i.replacement_of is None]
        waiting = len(waits)
        makes_room = any(gives_room(unhealthy[0], i.placement_reason) for i in waits)
        room = None if profile_limit is None else profile_limit - state.occupying_count
        plan = policy.plan_replacement(
            list(by_id), desired=group.desired_capacity, in_service=len(state.provisioned),
            pending=state.pending_count - waiting,
            total=state.serving_count + len(state.replacements) + state.replacing,
            replacing=len(replaced), terminating_unhealthy=sum(
                1 for i in state.draining
                if i.health_status == lifecycle.UNHEALTHY and str(i.instance_id) not in state.gone),
            min_pct=group.min_healthy_percentage, max_pct=group.max_healthy_percentage,
            room=0 if makes_room else room,
        )
        if not makes_room:
            self._warn_no_room(group, plan, "unhealthy instances")
        return await self._replace_instances(
            db, group, by_id, plan,
            lambda inst, name: (f"An instance was started to replace the unhealthy instance {name} "
                                f"({inst.health_status_reason or 'unhealthy'})"),
            lambda inst, name: (f"An unhealthy instance was taken out of service "
                                f"({inst.health_status_reason or 'unhealthy'})"),
        )

    async def _make_way(self, db, group, state: GroupState) -> bool:
        """
        A replacement launched first that finds no host (a hard affinity rule, every host has a
        VM of the group) would wait forever for the instance that waits for it: that one is
        terminated first, and the replacement starts on the host it leaves, if that may help
        (gives_room). Healthy instances leave one at a time, each once nothing else waits or
        leaves. True when one started to.
        """
        waiting = [i for i in state.waiting if i.replacement_of is not None]
        if not waiting:
            return False
        serving = {str(i.instance_id): i for i in state.provisioned}
        busy = len(waiting) < len(state.waiting) or any(str(i.instance_id) not in state.gone for i in state.draining)
        notice = group.termination_notice_seconds or 0
        moved = False
        for new in sorted(waiting, key=lambda i: policy.ensure_aware(i.created_at)):
            old = serving.get(str(new.replacement_of))
            if old is None or str(old.instance_id) in self._deleting:
                continue
            if busy and old.health_status != lifecycle.UNHEALTHY:
                continue
            if not gives_room(old, new.placement_reason):
                continue
            if replaced_for_health(old) and lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY) is not None:
                continue
            termination_time = self.clock() + timedelta(seconds=notice) if notice else None
            if not await terminate_replaced_first(db, new.instance_id, old.instance_id, termination_time):
                continue
            busy = moved = True
            name = await self._vm_name(old, group.naming_template)
            new_name = await self._vm_name(new, group.naming_template)
            logger.warning(f"[{group.name}:{name}] No host is suitable for its replacement {new_name}: it is "
                           f"terminated first")
            self.notifier.send_warning(f"[{group.name}] No host is suitable for {new_name}, the replacement of "
                                       f"{name}: {name} is terminated first", vm_id=str(old.instance_id))
            await self._start_termination(
                group, old, name, f"An instance was taken out of service before its replacement {new_name} is in "
                                  f"service: no host is suitable for that one while it runs")
        return moved

    def _replacing_ids(self, gid: str, state: GroupState) -> set[str]:
        """The instances of the group whose replacement is being launched"""
        ids = {str(i.replacement_of) for i in state.replacements}
        return ids | {old for old, g in self._replacing.items() if g == gid}

    def _warn_no_room(self, group, plan: policy.ReplacementPlan, what: str):
        gid = str(group.id)
        if plan.no_room:
            logger.warning(f"[{group.name}] No room in the cluster profile for a replacement: {what} "
                           f"are terminated first")
            self.notifier.send_warning(
                f"[{group.name}] The cluster profile has no room to launch a replacement first: {what} "
                f"are terminated first", throttle_key=f"{gid}:replace-room"
            )
        else:
            self.notifier.reset(f"{gid}:replace-room")

    async def _replace_instances(self, db, group, by_id: dict, plan: policy.ReplacementPlan, launch_cause,
                                 terminate_cause) -> bool:
        """
        A replacement plan: replacements launched first (the instance leaves once its
        replacement is in service), or instances terminated first (the reconciliation fills the
        gap). The causes are functions of the instance and its name. True when something started.
        """
        gid = str(group.id)
        launch = self._launch.get(gid)
        for iid in plan.launch:
            if launch is None:
                self.notifier.send_error(f"[{group.name}] Cannot replace an instance: launch template version "
                                         f"{group.launch_template_version} not found", throttle_key=f"{gid}:launch")
                break
            name = await self._vm_name(by_id[iid], group.naming_template)
            info = replace(GroupInfo.of(group, launch), cause=launch_cause(by_id[iid], name))
            self._replacing[iid] = gid
            logger.info(f"[{group.name}:{name}] Launching a replacement first")
            self._spawn(self._create_instance(info, 1, replacement_of=iid), name=f"replace:{name}")

        notice = group.termination_notice_seconds or 0
        for iid in plan.terminate:
            inst = by_id[iid]
            name = await self._vm_name(inst, group.naming_template)
            termination_time = self.clock() + timedelta(seconds=notice) if notice else None
            if iid in self._deleting or not await mark_instance_draining(db, iid, termination_time):
                continue
            logger.info(f"[{group.name}:{name}] Terminating it first, the replacement is launched after")
            await self._start_termination(group, inst, name, terminate_cause(inst, name))
        return bool(plan.launch or plan.terminate)

    # ------------------------------------------------------------------
    # Instance refresh, maximum instance lifetime
    # ------------------------------------------------------------------

    async def _warmed_up(self, group, inst, now: datetime, warmup: int) -> bool:
        """
        A new instance counts as healthy: in service (its launching hooks completed) for the
        warmup, its load balancer members in service and not reported in error or offline.
        Whatever else a client waits for (a Kubernetes node Ready, ...) it waits for in a
        launching hook.
        """
        if inst.provisioned_at is None or policy.ensure_aware(inst.provisioned_at) + timedelta(seconds=warmup) > now:
            return False
        async with get_db() as db:
            members = await lb_crud.members_of_instance(db, inst.instance_id)
        if any(m.state != lb_crud.MEMBER_IN_SERVICE or m.operating_status in ("ERROR", "OFFLINE") for m in members):
            return False
        return True

    async def _refresh(self, db, group, state: GroupState, profile_limit: int | None) -> bool:
        """
        The active instance refresh of the group, like AWS: when it starts the instances to
        replace are chosen; then batch after batch, bounded by its minimum and maximum healthy
        percentage, is replaced by instances of the configuration of the group. A batch starts
        when nothing is launching or warming up, and not while waiting at a checkpoint. A new
        instance that fails to launch or is unhealthy fails the refresh (and rolls it back with
        auto_rollback). True when replacements were started.
        """
        refresh = await refresh_crud.active_refresh(db, group.id)
        await self._end_read(db)
        if refresh is None:
            self.refresh_stats.pop(str(group.id), None)
            return False
        now = self.clock()
        rid = refresh.id
        if refresh.instance_ids is None:
            refresh = await self._choose_refresh_instances(group, state, refresh, now)
            if refresh is None:
                return False

        if refresh.status != lifecycle.REFRESH_CANCELLING and await self._cancel_outdated_launches(group, state, refresh):
            return True

        ids = list(refresh.instance_ids)
        chosen = set(ids)
        serving = {str(i.instance_id) for i in state.serving}
        remaining = [iid for iid in ids if iid in serving]
        percentage = policy.refresh_percentage(len(ids), len(remaining))
        self.refresh_stats[str(group.id)] = (refresh.status, percentage)
        rolling_back = refresh.status == lifecycle.REFRESH_ROLLBACK_IN_PROGRESS
        start = policy.ensure_aware(refresh.start_time)

        # new instances: of the version replaced with, in service since the refresh started, not
        # among those it replaces (an unhealthy one may be terminating already)
        target = (refresh.target_launch_template_id, refresh.target_launch_template_version)
        new = [i for i in state.instances if str(i.instance_id) not in chosen and i.provisioned_at is not None
               and (i.launch_template_id, i.launch_template_version) == target
               and policy.ensure_aware(i.provisioned_at) >= start]
        sick = next((i for i in new if i.health_status == lifecycle.UNHEALTHY), None)
        provisioned = {str(i.instance_id) for i in state.provisioned}
        new = [i for i in new if str(i.instance_id) in provisioned]
        if sick is not None and refresh.status != lifecycle.REFRESH_CANCELLING:
            name = await self._vm_name(sick, group.naming_template)
            await self._fail_refresh(group, rid, f"The new instance {name} is unhealthy: "
                                                 f"{sick.health_status_reason or 'unhealthy'}")
            return False
        warming = [i for i in new if not await self._warmed_up(group, i, now, refresh.instance_warmup)]
        launching = len(state.replacements) + state.replacing + state.pending_count
        busy = launching + len(warming)

        async def progress(reason: str | None):
            async with get_db() as session:
                await refresh_crud.record_progress(session, rid, len(remaining), percentage, reason)

        if refresh.status == lifecycle.REFRESH_CANCELLING:
            if busy:
                await progress(f"Cancelling: waiting for {busy} instance(s) being launched or warming up")
                return False
            async with get_db() as session:
                await refresh_crud.finish_refresh(session, rid, lifecycle.REFRESH_CANCELLED,
                                                  "Cancelled via the API", now)
            self._refresh_ended(group, lifecycle.REFRESH_CANCELLED)
            logger.info(f"[{group.name}] Instance refresh {rid} cancelled")
            return False
        if not remaining and not busy:
            status = lifecycle.REFRESH_ROLLBACK_SUCCESSFUL if rolling_back else lifecycle.REFRESH_SUCCESSFUL
            async with get_db() as session:
                await refresh_crud.finish_refresh(session, rid, status, None, now)
            self._refresh_ended(group, status)
            logger.info(f"[{group.name}] Instance refresh {rid}: {status}")
            self.notifier.send_info(f"[{group.name}] Instance refresh {rid}: {status}")
            return False
        until = policy.ensure_aware(refresh.checkpoint_until)
        if until is not None and now < until:
            return False
        if busy:
            waiting = len(state.waiting)
            await progress(f"Waiting for {busy} instance(s) being launched or warming up"
                           + (f", {waiting} of them wait for a suitable host" if waiting else ""))
            return False
        last = refresh.last_checkpoint
        checkpoint = policy.next_checkpoint(refresh.checkpoint_percentages, last, percentage)
        if checkpoint is not None:
            last = checkpoint
            wait = timedelta(seconds=refresh.checkpoint_delay)
            async with get_db() as session:
                await refresh_crud.wait_at_checkpoint(
                    session, rid, checkpoint, now + wait,
                    f"Waiting at checkpoint {checkpoint}% until {(now + wait).isoformat()}")
            logger.info(f"[{group.name}] Instance refresh {rid} reached checkpoint {checkpoint}%")
            if wait:
                return False

        replacing = self._replacing_ids(str(group.id), state)
        todo = policy.refresh_candidates(
            [i for i in state.provisioned if str(i.instance_id) not in replacing
             and str(i.instance_id) not in self._deleting],
            remaining, refresh.scale_in_protected_instances,
            unhealthy=lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY) is not None)
        if not todo:
            waiting = [i for i in state.serving if str(i.instance_id) in set(remaining)]
            protected = sum(1 for i in waiting if i.protected_from_scale_in)
            await progress(f"Waiting for scale-in protection to be removed from {protected} instance(s)"
                           if protected and refresh.scale_in_protected_instances == lifecycle.PROTECTED_WAIT
                           else f"Waiting for {len(waiting)} instance(s) to be in service and healthy")
            return False
        # a batch does not go past the next checkpoint
        ahead = [c for c in refresh.checkpoint_percentages or () if last < c < 100]
        if ahead:
            todo = todo[:max(1, math.ceil(len(ids) * min(ahead) / 100) - (len(ids) - len(remaining)))]
        by_id = {str(i.instance_id): i for i in todo}
        plan = policy.plan_replacement(
            list(by_id), desired=group.desired_capacity, in_service=len(state.provisioned), pending=0,
            total=state.serving_count + len(state.replacements) + state.replacing, replacing=0,
            terminating_unhealthy=0, min_pct=refresh.min_healthy_percentage,
            max_pct=refresh.max_healthy_percentage,
            room=None if profile_limit is None else profile_limit - state.occupying_count,
        )
        self._warn_no_room(group, plan, "the instances of the instance refresh")
        what = "the rollback of instance refresh" if rolling_back else "instance refresh"
        started = await self._replace_instances(
            db, group, by_id, plan,
            lambda inst, name: f"An instance was started to replace instance {name} as part of {what} {rid}",
            lambda inst, name: f"An instance was taken out of service in response to {what} {rid}",
        )
        count = len(plan.launch) + len(plan.terminate)
        leaving = set(plan.terminate)
        remaining = [iid for iid in remaining if iid not in leaving]
        percentage = policy.refresh_percentage(len(ids), len(remaining))
        await progress(f"Replacing {count} instance(s)" if count else None)
        return started

    async def _cancel_outdated_launches(self, group, state: GroupState, refresh) -> int:
        """
        A refresh waits for every instance being launched. One of another version than the group
        launches now (created just before the refresh, or by the one that failed before) would be
        replaced as soon as it is in service: it is not waited for but deleted.
        """
        launch = self._launch.get(str(group.id))
        outdated = [i for i in state.launching if not policy.is_current(i, launch)
                    and (not i.protected_from_scale_in
                         or refresh.scale_in_protected_instances == lifecycle.PROTECTED_REFRESH)]
        return await self._cancel_launches(
            group, outdated, f"An instance that was not in service yet was deleted in response to instance refresh "
                             f"{refresh.id}: the group launches another launch template version now")

    async def _choose_refresh_instances(self, group, state: GroupState, refresh, now: datetime):
        """
        The refresh (or its rollback) starts: the instances serving, but those already of the
        version to replace with when skipping matching ones (a rollback always does) and those
        protected from scale in under 'Ignore'
        """
        async with get_db() as db:
            target = await refresh_crud.resolve_target(db, group)
        if target is None:
            await self._fail_refresh(group, refresh.id, f"Launch template version {group.launch_template_version} "
                                                        f"of {group.launch_template_id} not found")
            return None
        skip = refresh.skip_matching or refresh.status == lifecycle.REFRESH_ROLLBACK_IN_PROGRESS
        ignore_protected = refresh.scale_in_protected_instances == lifecycle.PROTECTED_IGNORE
        profiles = self._group_profiles.get(str(group.id))
        # an instance matches with the version and the vNIC profiles the group launches with
        ids = [str(i.instance_id) for i in state.serving
               if not (skip and (i.launch_template_id, i.launch_template_version) == target
                       and networks_current(i, profiles))
               and not (ignore_protected and i.protected_from_scale_in)]
        async with get_db() as db:
            row = await refresh_crud.choose_instances(db, refresh.id, target, ids, now)
        if row is not None:
            logger.info(f"[{group.name}] Instance refresh {refresh.id} ({row.status}): {len(ids)} instance(s) to "
                        f"replace with launch template version {target[1]}")
        return row

    async def _fail_refresh(self, group, refresh_id, reason: str):
        async with get_db() as db:
            row = await refresh_crud.fail_refresh(db, refresh_id, reason, self.clock())
        if row is not None:
            self._refresh_failed(group.name, row)

    def _refresh_ended(self, group, status: str):
        self.refresh_stats.pop(str(group.id), None)
        telemetry.REFRESHES.inc(group=group.name, status=status)

    def _refresh_failed(self, group_name: str, row):
        # with auto_rollback the status is RollbackInProgress already: it failed all the same
        rollback_failed = row.status == lifecycle.REFRESH_ROLLBACK_FAILED
        telemetry.REFRESHES.inc(group=group_name, status=row.status if rollback_failed else lifecycle.REFRESH_FAILED)
        self.refresh_stats.pop(str(row.autoscaling_group_id), None)
        logger.error(f"[{group_name}] Instance refresh {row.id}: {row.status} ({row.status_reason})")
        self.notifier.send_error(f"[{group_name}] Instance refresh {row.id}: {row.status} ({row.status_reason})")

    async def _replace_expired(self, db, group, state: GroupState, profile_limit: int | None) -> bool:
        """
        Instances in service longer than the maximum instance lifetime of the group are
        replaced by its instance maintenance policy (90 / 100 without one), a batch when
        nothing is launching or warming up; not while an instance refresh is active. Unhealthy
        instances are replaced by their health check, protected ones are not replaced. While
        unhealthy ones stay because ReplaceUnhealthy is suspended, no healthy one is taken out.
        """
        lifetime = group.max_instance_lifetime
        if not lifetime:
            return False
        if (lifecycle.suspension(group, lifecycle.REPLACE_UNHEALTHY) is not None
                and any(i.health_status == lifecycle.UNHEALTHY for i in state.provisioned)):
            return False
        refreshing = await refresh_crud.active_refresh(db, group.id) is not None
        await self._end_read(db)
        if refreshing:
            return False
        now = self.clock()
        replacing = self._replacing_ids(str(group.id), state)
        expired = [i for i in policy.expired_instances(state.provisioned, lifetime, now)
                   if i.health_status != lifecycle.UNHEALTHY and not i.protected_from_scale_in
                   and str(i.instance_id) not in replacing and str(i.instance_id) not in self._deleting]
        if not expired:
            return False
        async with get_db() as session:
            await refresh_crud.recommend_rebalance(session, [i.instance_id for i in expired], now)
        grace = timedelta(seconds=group.health_check_grace_period or 0)
        warming = sum(1 for i in state.provisioned if policy.ensure_aware(i.provisioned_at) + grace > now)
        if len(state.replacements) + state.replacing + state.pending_count + warming:
            return False
        by_id = {str(i.instance_id): i for i in expired}
        plan = policy.plan_replacement(
            list(by_id), desired=group.desired_capacity, in_service=len(state.provisioned), pending=0,
            total=state.serving_count + len(state.replacements) + state.replacing, replacing=0,
            terminating_unhealthy=0,
            min_pct=group.min_healthy_percentage if group.instance_maintenance_policy else lifecycle.DEFAULT_MIN_HEALTHY,
            max_pct=group.max_healthy_percentage if group.instance_maintenance_policy else lifecycle.DEFAULT_MAX_HEALTHY,
            room=None if profile_limit is None else profile_limit - state.occupying_count,
        )
        self._warn_no_room(group, plan, "instances past their maximum lifetime")
        return await self._replace_instances(
            db, group, by_id, plan,
            lambda inst, name: f"An instance was started to replace instance {name}, which reached its maximum "
                               f"instance lifetime",
            lambda inst, name: "An instance was taken out of service because it reached its maximum instance "
                               "lifetime",
        )

    # ------------------------------------------------------------------
    # Instance names
    # ------------------------------------------------------------------

    async def _vm_name(self, inst, naming_template: str) -> str:
        """Real VM name (cached), falling back to the name the controller gives new VMs"""
        try:
            name = await self.ovirt.get_vm_name(str(inst.instance_id))
            if name:
                return name
        except Exception as e:
            logger.debug(f"[controller] Could not read name of VM {inst.instance_id}: {e}")
        return new_instance_name(naming_template, inst.id)

    async def _vm_names(self, instances, naming_template: str) -> dict[str, str]:
        names = await asyncio.gather(*(self._vm_name(inst, naming_template) for inst in instances))
        return {str(inst.instance_id): name for inst, name in zip(instances, names)}

    # ------------------------------------------------------------------
    # Scale out
    # ------------------------------------------------------------------

    async def _create_instances(self, group, count: int, state: GroupState, profile_limit: int | None) -> int:
        """Schedule `count` VM creations in the background (bounded by the cluster profile)"""
        if state.waiting:
            logger.info(f"[{group.name}] {len(state.waiting)} instance(s) wait for a suitable host: no other is "
                        f"created until one is found")
            return 0
        if profile_limit is not None:
            # draining, standby instances and replacements still use cluster resources
            count = min(count, profile_limit - state.occupying_count)

        if count <= 0:
            logger.info(f"[{group.name}] Cannot scale up (limit reached)")
            self.notifier.send_warning(
                f"[{group.name}] Cannot scale up (limit reached)", throttle_key=f"{group.id}:limit"
            )
            return 0

        launch = self._launch.get(str(group.id))
        if launch is None:
            self.notifier.send_error(
                f"[{group.name}] Cannot scale up: launch template version {group.launch_template_version} "
                f"not found, or the vNIC profiles or affinity groups of the group not ready",
                throttle_key=f"{group.id}:launch"
            )
            telemetry.FAILURES.inc(group=group.name, operation=telemetry.CREATE)
            return 0
        self.notifier.reset(f"{group.id}:launch")
        if not await self._still_launches(group, launch):
            logger.info(f"[{group.name}] The launch template version of the group has just changed, the next cycle "
                        f"creates the instances")
            return 0

        serving = state.serving_count
        info = replace(GroupInfo.of(group, launch), cause=(
            f"An instance was started in response to a difference between desired and actual capacity, "
            f"increasing the capacity from {serving} to {serving + count} (desired {group.desired_capacity})"
        ))
        self._creating[info.id] += count
        for task_num in range(1, count + 1):
            self._spawn(self._create_instance(info, task_num), name=f"create:{group.name}")
        logger.info(f"[{group.name}] Scheduled {count} instance creation task(s)")
        return count

    @staticmethod
    async def _still_launches(group, launch: LaunchSpec) -> bool:
        """False when the group launches another version by now than the one this evaluation read at its start"""
        async with get_db() as db:
            fresh = await get_autoscaling_group(db, group.id)
            if fresh is None:
                return False
            version = await resolve_launch_template_version(db, fresh.launch_template_id, fresh.launch_template_version)
        return version is not None and (str(version.launch_template_id), version.version_number) == \
            (str(launch.launch_template_id), launch.version_number)

    async def _create_instance(self, info: GroupInfo, task_num: int, replacement_of: str | None = None):
        """
        Create the VM and its DB row, then bring it up and provision it. A replacement
        (replacement_of) is counted in self._replacing instead of self._creating.
        """
        # The DB id is chosen first, so the VM gets its final name right away (no rename)
        db_id = uuid.uuid4()
        name = new_instance_name(info.naming_template, db_id)
        token = lc.new_token()

        # "VM created -> row written" is not interrupted by cancellation (shutdown, lost
        # leadership): a VM without a DB row would never be cleaned up
        creation = asyncio.ensure_future(self._create_vm_with_row(info, db_id, name, task_num, token, replacement_of))
        self._critical.add(creation)
        creation.add_done_callback(self._critical.discard)
        ovirt_id = await asyncio.shield(creation)

        if ovirt_id is not None:
            await self._bring_up(info, ovirt_id, name, resume=False, token=token)

    async def _create_vm_with_row(self, info: GroupInfo, db_id: uuid.UUID, name: str, task_num: int,
                                  token: str | None = None, replacement_of: str | None = None) -> str | None:
        """Returns the oVirt id, or None when nothing was created"""
        ctx = f"[{info.name}:{name}]"
        ovirt_id = None
        disk_ids = None
        launch = info.launch
        try:
            specs = await self.ovirt.get_template_specs(launch.template_id)
            initialization = build_initialization(specs.get("init"), launch.initialization, vm_name=name,
                                                  group=info.name, tags=info.tags, instance_token=token,
                                                  api_url=config.public_api_url())
            logger.info(f"{ctx} Task #{task_num}: creating VM (launch template version {launch.version_number})")
            vm = await self.ovirt.create_vm(name, launch, initialization)
            ovirt_id = str(vm.id)
            # The disks it was created with: the only ones deleted with it
            disk_ids = await self.ovirt.get_vm_disk_ids(ovirt_id)
            async with get_db() as db:
                await create_instance(
                    db,
                    {
                        "instance_id": ovirt_id,
                        "status": str(vm.status),
                        "autoscaling_group_id": info.id,
                        "provisioned": False,
                        "launch_template_id": launch.launch_template_id,
                        "launch_template_version": launch.version_number,
                        "lifecycle_state": lifecycle.PENDING,
                        "protected_from_scale_in": info.protect_new,
                        "instance_token": token,
                        "replacement_of": replacement_of,
                        "vnic_profile_ids": dict(launch.group_profiles) or None,
                        "disk_ids": disk_ids,
                        # put in them before its first start (_prepare)
                        "affinity_group_ids": list(launch.group_affinity) or None,
                    },
                    id=db_id
                )
                await lc.add_activity(db, info.id, lifecycle.ACTIVITY_LAUNCH, f"Launching a new VM: {name}",
                                      self.clock(), instance_id=ovirt_id, cause=info.cause)
            telemetry.ACTIONS.inc(group=info.name, action="instance_created")
            return ovirt_id
        except Exception as e:
            telemetry.FAILURES.inc(group=info.name, operation=telemetry.CREATE)
            logger.exception(f"{ctx} Task #{task_num}: VM creation failed: {e}")
            if ovirt_id is not None:
                # The VM exists but has no DB row: remove it so it does not leak
                own = OwnDisks(ids=frozenset(disk_ids) if disk_ids is not None else None,
                               template_id=launch.template_id)
                try:
                    removed = (await self.ovirt.destroy_vm(ovirt_id, ctx, own)
                               and await self.ovirt.delete_own_disks(ovirt_id, ctx, own))
                    error = self.ovirt.delete_errors.pop(ovirt_id, None)
                except Exception as destroy_error:
                    removed, error = False, str(destroy_error)
                if not removed:
                    logger.error(f"{ctx} Could not remove VM without DB row, remove it manually: {error}")
                    self.notifier.send_error(f"[{info.name}] VM {name} failed to launch and could not be deleted, "
                                             f"the service no longer manages it: delete it by hand ({error})",
                                             vm_id=ovirt_id)
            await self._record_activity(info.id, info.name, lifecycle.ACTIVITY_LAUNCH, f"Launching a new VM: {name}",
                                        None, name, cause=info.cause, status=lifecycle.FAILED,
                                        status_message=str(e), event=lifecycle.LAUNCH_ERROR)
            return None
        finally:
            if replacement_of is not None:
                self._replacing.pop(replacement_of, None)
            else:
                self._creating[info.id] -= 1

    async def _bring_up(self, info: GroupInfo, ovirt_id: str, name: str, resume: bool, token: str | None = None):
        """
        Start the VM and wait for its IP, then the launching lifecycle hooks run (Pending:Wait)
        or the instance is in service. While the engine does not answer (a restart) the launch
        waits, then goes on. Every other failure marks the instance 'failed', so the watchdog
        replaces it. The deletion of the instance cancels the launch (_stop_bring_up).
        """
        ctx = f"[{info.name}:{name}]"
        self._bring_ups[ovirt_id] = asyncio.current_task()
        try:
            for outages in range(1, MAX_LAUNCH_OUTAGES + 2):
                try:
                    await self._launch_steps(info, ovirt_id, name, ctx, resume, token)
                    return
                except Exception as e:
                    if not is_outage(e) or outages > MAX_LAUNCH_OUTAGES:
                        raise
                    logger.warning(f"{ctx} The engine does not answer, the launch waits for it: {e}")
                    if not await self._engine_is_back(ovirt_id):
                        raise
                    logger.info(f"{ctx} The engine answers again, the launch goes on")
        except VmNotFound:
            try:
                clean = await self.ovirt.delete_own_disks(ovirt_id, ctx, await self._own_disks(ovirt_id))
            except Exception as e:
                logger.error(f"{ctx} Could not read the disks the VM was created with: {e}")
                clean = False
            if not clean:
                # its row names the disks: the deletion of the failed instance tries again
                await self._mark_failed(ovirt_id, ctx, "The VM disappeared from oVirt", info, name)
                return
            telemetry.FAILURES.inc(group=info.name, operation=telemetry.LAUNCH)
            logger.error(f"{ctx} VM disappeared from oVirt, removing it from DB")
            async with get_db() as db:
                await delete_instance(db, ovirt_id)
                await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_LAUNCH, lifecycle.FAILED, self.clock(),
                                         "The VM disappeared from oVirt")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"{ctx} Bring-up failed: {e}")
            await self._mark_failed(ovirt_id, ctx, str(e), info, name)
        finally:
            if self._bring_ups.get(ovirt_id) is asyncio.current_task():
                del self._bring_ups[ovirt_id]

    async def _launch_steps(self, info: GroupInfo, ovirt_id: str, name: str, ctx: str, resume: bool,
                            token: str | None):
        """What _bring_up does, from the start: every step can be repeated"""
        if not await self.ovirt.wait_until_created(ovirt_id, ctx):
            await self._mark_failed(ovirt_id, ctx, "VM did not become ready", info, name)
            return

        if info.launch is not None:
            await self._prepare(info, ovirt_id, name, ctx, token)

        attempt = 0
        pause = self.placement_retry_delay
        while True:
            try:
                started = await self.ovirt.start_vm(ovirt_id, ctx)
            except NoSuitableHost as e:
                if await self._waits_for_host(info, ovirt_id, name, ctx, e):
                    news = await self._placement_news(str(info.id), pause)
                    pause = self.placement_retry_delay if news else min(2 * pause, self.placement_retry_max)
                    continue  # however long it takes: not one of the attempts
                logger.error(f"{ctx} Error starting VM: {e}")
                started = False
            else:
                await self._host_found(info, ovirt_id, ctx)
            if started:
                break
            attempt += 1
            if attempt >= self.start_retries:
                await self._mark_failed(ovirt_id, ctx, f"VM did not start after {self.start_retries} attempts",
                                        info, name)
                return
            # why is logged by start_vm: an error, or only a slow start
            logger.info(
                f"{ctx} The VM is not up yet, attempt {attempt}/{self.start_retries}, "
                f"next one in {self.start_delay}s..."
            )
            await asyncio.sleep(self.start_delay)

        async with get_db() as db:
            await set_instance_status(db, ovirt_id, "up")

        logger.info(f"{ctx} Waiting for IP address...")
        result = await self.ovirt.wait_for_vm_ip(ovirt_id, ctx, timeout=config.OVIRT_VM_IP_TIMEOUT, interval=5)
        if not result:
            await self._mark_failed(ovirt_id, ctx, f"no IP within {config.OVIRT_VM_IP_TIMEOUT}s", info, name)
            return

        vm_name, vm_ip = result
        if ovirt_id in self._deleting:
            logger.info(f"{ctx} The instance is being deleted, it is not put in service")
            return
        if await self._start_launching_hooks(info, ovirt_id, vm_name, vm_ip, ctx):
            return
        if not await self._enter_service(info, ovirt_id, ctx, vm_name, vm_ip=vm_ip, announce=not resume):
            return
        logger.info(f"{ctx} VM ready at {vm_ip}, the instance is in service")

    async def _waits_for_host(self, info: GroupInfo, ovirt_id: str, name: str, ctx: str, refusal: NoSuitableHost) -> bool:
        """
        The engine found no host for the VM: a hard affinity rule, the hosts are full, or none is
        up. The instance keeps its VM and waits, another VM would find none either. False: a
        failed start. That is the answer during an instance refresh without an affinity rule
        behind it, so that a version too big for the hosts fails the refresh (and is rolled back).
        """
        async with get_db() as db:
            inst = await get_instance(db, ovirt_id)
            if inst is None:
                return False
            if not (refusal.affinity or inst.placement_reason) and await refresh_crud.active_refresh(db, info.id):
                return False
            first = inst.placement_reason is None
            replacement = inst.replacement_of is not None
            if first:
                await set_instance_status(db, ovirt_id, "down")  # created, and off for as long as it waits
            await set_placement_reason(db, ovirt_id, str(refusal))
        if first:
            logger.warning(f"{ctx} No host is suitable for the VM, it waits for one: {refusal}")
            if not (replacement and refusal.affinity):  # the instance to replace makes way then (_make_way)
                self.notifier.send_warning(
                    f"[{info.name}] No host is suitable for {name}, it waits for one: {refusal}",
                    vm_id=ovirt_id, throttle_key=f"{info.id}:placement")
        return True

    async def _placement_news(self, gid: str, timeout: float) -> bool:
        """
        Pause before the VM is started again: True when something changed meanwhile that may give
        it a host (_wake_waiting), False when the time is up
        """
        event = self._placement_events.setdefault(gid, asyncio.Event())
        try:
            async with asyncio.timeout(timeout):
                await event.wait()
            return True
        except TimeoutError:
            return False

    async def _cancel_outdated_waiting(self, group, state: GroupState) -> int:
        """
        The group launches another launch template version now, maybe a smaller one that fits: an
        instance of the former one does not go on waiting, its VM has never run
        """
        launch = self._launch.get(str(group.id))
        return await self._cancel_launches(
            group, [i for i in state.waiting if not policy.is_current(i, launch)],
            "An instance that waited for a suitable host was deleted: the group launches another launch template "
            "version now")

    async def _wake_waiting(self, group, state: GroupState):
        """
        The engine logs an error for every start it refuses, so a VM that waits for a host is
        started again less and less often. Once another instance has left, a host has come up or
        the setting has changed it is tried at once.
        """
        gid = str(group.id)
        if not state.waiting:
            self._placement_seen.pop(gid, None)
            return
        try:
            hosts = await self.ovirt.up_hosts()
        except Exception as e:
            logger.warning(f"[{group.name}] Could not read the hosts, the waiting VMs are tried later: {e}")
            return
        others = frozenset(str(i.instance_id) for i in state.instances
                           if not i.placement_reason and str(i.instance_id) not in state.gone)
        now = (hosts, others, repr(group.affinity))
        before = self._placement_seen.get(gid)
        self._placement_seen[gid] = now
        if before is not None and before != now:
            event = self._placement_events.pop(gid, None)
            if event is not None:
                event.set()

    async def _host_found(self, info: GroupInfo, ovirt_id: str, ctx: str):
        async with get_db() as db:
            waited = await set_placement_reason(db, ovirt_id, None)
        if waited:
            logger.info(f"{ctx} A host was found for the VM")
            self.notifier.reset(f"{info.id}:placement")

    async def _engine_is_back(self, ovirt_id: str) -> bool:
        """Wait until the engine answers a request about the VM; False when it does not in time"""
        deadline = time.monotonic() + self.engine_outage_timeout
        while time.monotonic() < deadline:
            await asyncio.sleep(self.engine_outage_delay)
            try:
                await self.ovirt.get_vm(ovirt_id)
                return True
            except Exception as e:
                if not is_outage(e):
                    raise
        return False

    async def _stop_bring_up(self, ovirt_id: str):
        """The VM is going to be deleted: its launch must not start it again, nor report a failure"""
        task = self._bring_ups.get(ovirt_id)
        if task is not None and task is not asyncio.current_task():
            task.cancel()
            await asyncio.wait([task])

    async def _start_launching_hooks(self, info: GroupInfo, ovirt_id: str, vm_name: str, vm_ip: str | None,
                                     ctx: str) -> bool:
        """Pending -> Pending:Wait with an action for every launching hook; False without hooks"""
        async with get_db() as db:
            hooks = await lc.list_hooks(db, info.id, lifecycle.LAUNCHING)
            if not hooks:
                return False
            inst = await get_instance(db, ovirt_id)
            if inst is None:
                return True
            actions = await lc.start_actions(db, inst, hooks, lifecycle.LAUNCHING, self.clock(),
                                             lifecycle.PENDING_WAIT, [lifecycle.PENDING])
            token = inst.instance_token
        if not actions:
            logger.info(f"{ctx} The instance is no longer pending, launching hooks are not run")
            return True
        logger.info(f"{ctx} VM ready at {vm_ip}; waiting for lifecycle hook(s) "
                    f"{', '.join(h.name for h in hooks)} (Pending:Wait)")
        await self._send_action_messages(info.id, info.name, info.tags, ovirt_id, vm_name, [vm_ip] if vm_ip else [],
                                         actions, token)
        return True

    async def _vm_size(self, launch: LaunchSpec) -> tuple[int, float]:
        """vCPUs and GiB of RAM of a VM of the version: its own, the instance type's or the template's"""
        if launch.instance_type_id:
            base = await self.ovirt.get_instance_type_specs(launch.instance_type_id)
        else:
            base = await self.ovirt.get_template_specs(launch.template_id)
        return policy.vm_size(base, launch.cpu, launch.memory_gb)

    async def _prepare(self, info: GroupInfo, ovirt_id: str, name: str, ctx: str, token: str | None = None):
        """What the version needs once the VM exists, before its first start"""
        launch = info.launch
        specs = await self.ovirt.get_template_specs(launch.template_id)
        script = (launch.initialization or {}).get("custom_script") or (specs.get("init") or {}).get("custom_script")
        initialization = None
        if uses_vm_id(script):
            initialization = build_initialization(specs.get("init"), launch.initialization, vm_name=name,
                                                  group=info.name, tags=info.tags, vm_id=ovirt_id,
                                                  instance_token=token, api_url=config.public_api_url())
        await self.ovirt.prepare_vm(ovirt_id, launch, initialization, ctx)

    async def _enter_service(self, info: GroupInfo, ovirt_id: str, ctx: str, vm_name: str | None,
                             vm_ip: str | None = None, announce: bool = True) -> bool:
        """
        The instance is registered in the load balancer pools of its group, then it is in
        service. Registration is retried until [LOAD_BALANCING] register-timeout: the port of a
        new VM may still be coming; after that the instance fails (and is replaced).
        """
        deadline = self.clock() + timedelta(seconds=config.LB_REGISTER_TIMEOUT)
        while True:
            if ovirt_id in self._deleting:
                logger.info(f"{ctx} The instance is being deleted, it is not put in service")
                return False
            try:
                created = await self.lb.register(info.id, ovirt_id, vm_name or ovirt_id)
                if created:
                    logger.info(f"{ctx} Registered in {created} load balancer pool(s)")
                break
            except (RegistrationPending, ProviderError) as e:
                if self.clock() >= deadline:
                    await self._mark_failed(ovirt_id, ctx, f"Not registered in the load balancer pools within "
                                                           f"{config.LB_REGISTER_TIMEOUT}s: {e}", info, vm_name)
                    return False
                logger.warning(f"{ctx} Not registered in the load balancer pools yet: {e}")
                await asyncio.sleep(self.register_retry_delay)
        return await self._mark_in_service(ovirt_id, ctx, info, vm_name, vm_ip=vm_ip, announce=announce)

    def _spawn_enter_service(self, group, ovirt_id: str, name: str):
        """Launching hooks completed, or the instance left standby: register it, then in service"""
        async def run():
            ctx = f"[{group.name}:{name}]"
            info = GroupInfo.of(group)
            try:
                await self._enter_service(info, ovirt_id, ctx, name)
            except VmNotFound:
                logger.error(f"{ctx} VM disappeared from oVirt")
                await self._mark_failed(ovirt_id, ctx, "The VM disappeared from oVirt", info, name)

        self._spawn_once(f"enter:{ovirt_id}", run)

    async def _mark_in_service(self, ovirt_id: str, ctx: str, info: GroupInfo | None = None,
                               vm_name: str | None = None, attempts: int = 6, vm_ip: str | None = None,
                               announce: bool = True) -> bool:
        """
        Pending / Pending:Wait -> InService. Retried: if this write is lost, the healthy VM looks
        stuck in provisioning and the watchdog would replace it. A replacement takes the place
        of the instance it replaces: that one starts its termination. A new VM is announced in
        the oVirt events (after its launching hooks too, not when it leaves standby, and not
        when `announce` is False: an instance resumed after a restart).
        """
        for attempt in range(1, attempts + 1):
            try:
                async with get_db() as db:
                    done, replaced = await mark_instance_in_service(db, ovirt_id, self.clock())
                    exited_standby, created_at = False, None
                    if done:
                        inst = await get_instance(db, ovirt_id)
                        created_at = inst.created_at if inst is not None else None
                        await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_LAUNCH, lifecycle.SUCCESSFUL,
                                                 self.clock())
                        exited_standby = await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_EXIT_STANDBY,
                                                                  lifecycle.SUCCESSFUL, self.clock())
                break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if attempt == attempts:
                    logger.error(f"{ctx} Could not mark the instance as in service: {e}")
                    return False
                logger.warning(f"{ctx} Could not mark the instance as in service ({e}), retrying")
                await asyncio.sleep(min(2 ** attempt, 30))
        if not done:
            logger.info(f"{ctx} The instance is no longer pending, it is not put in service")
            return False
        if info is not None and not exited_standby and announce:
            where = f" at {vm_ip}" if vm_ip else ""
            self.notifier.send_info(f"[{info.name}] New VM {vm_name or ovirt_id} is in service{where}", vm_id=ovirt_id)
        if info is not None and not exited_standby:
            if created_at is not None:
                telemetry.LAUNCH_DURATION.observe(max(0.0, (self.clock() - created_at).total_seconds()),
                                                  group=info.name)
            await self._notify_group(info.id, info.name, lifecycle.LAUNCH, ovirt_id, vm_name,
                                     f"Launching a new VM: {vm_name}", info.cause, lifecycle.SUCCESSFUL)
        if replaced is not None and info is not None:
            await self._replaced(info, replaced, vm_name or ovirt_id)
        return True

    async def _replaced(self, info: GroupInfo, old, new_name: str):
        """The replacement is in service: the instance it replaces leaves like a scale in (notice, drain, hooks)"""
        hostname = await self._vm_name(old, info.naming_template)
        logger.info(f"[{info.name}:{hostname}] Replaced by {new_name}, terminating")
        if old.health_status == lifecycle.UNHEALTHY:
            cause = f"An unhealthy instance was replaced by {new_name} ({old.health_status_reason or 'unhealthy'})"
        else:
            async with get_db() as db:
                refresh = await refresh_crud.active_refresh(db, info.id)
            if refresh is not None and str(old.instance_id) in (refresh.instance_ids or ()):
                what = ("the rollback of instance refresh" if refresh.status == lifecycle.REFRESH_ROLLBACK_IN_PROGRESS
                        else "instance refresh")
                cause = f"An instance was replaced by {new_name} as part of {what} {refresh.id}"
            elif old.rebalance_recommended_at is not None:
                cause = f"An instance was replaced by {new_name}: it reached its maximum instance lifetime"
            else:
                cause = f"An instance was replaced by {new_name}"
        await self._start_termination(info, old, hostname, cause)

    async def _mark_failed(self, ovirt_id: str, ctx: str, reason: str, info: GroupInfo, vm_name: str | None = None):
        logger.error(f"{ctx} Marking instance as failed: {reason}")
        telemetry.FAILURES.inc(group=info.name, operation=telemetry.LAUNCH)
        try:
            async with get_db() as db:
                await update_instance(db, ovirt_id, {"status": FAILED})
                await lc.cancel_actions(db, ovirt_id, self.clock(), by="failed")
                await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_LAUNCH, lifecycle.FAILED, self.clock(),
                                         reason)
                await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_EXIT_STANDBY, lifecycle.FAILED,
                                         self.clock(), reason)
        except Exception as e:
            logger.error(f"{ctx} Could not mark instance as failed: {e}")
        try:
            async with get_db() as db:
                # a new instance of an instance refresh failed: so does the refresh
                refresh = await refresh_crud.launch_failed(db, ovirt_id, reason, self.clock())
            if refresh is not None:
                self._refresh_failed(info.name, refresh)
        except Exception as e:
            logger.error(f"{ctx} Could not check the instance refresh of the failed instance: {e}")
        await self._notify_group(info.id, info.name, lifecycle.LAUNCH_ERROR, ovirt_id, vm_name,
                                 f"Launching a new VM: {vm_name}", info.cause, lifecycle.FAILED, reason)

    async def recover_inflight_instances(self):
        """
        After a restart, continue bringing up instances that were still being provisioned
        """
        async with get_db() as db:
            instances = await get_unprovisioned_instances(db)
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)}
            launches = {}
            for inst in instances:
                key = (inst.launch_template_id, inst.launch_template_version)
                if inst.launch_template_id is not None and key not in launches:
                    version = await get_launch_template_version(db, *key)
                    launches[key] = LaunchSpec.of(version) if version is not None else None

        for inst in instances:
            ovirt_id = str(inst.instance_id)
            group = groups.get(str(inst.autoscaling_group_id))
            if group is None or group.marked_for_deletion or ovirt_id in self._deleting:
                continue
            name = await self._vm_name(inst, group.naming_template)
            logger.info(f"[{group.name}:{name}] Resuming provisioning after restart")
            # the version the VM was created with: it is prepared with that one, and the vNIC
            # profiles of the group it was created with
            launch = with_group_profiles(launches.get((inst.launch_template_id, inst.launch_template_version)),
                                         inst.vnic_profile_ids)
            launch = with_group_affinity(launch, inst.affinity_group_ids)
            self._spawn(self._bring_up(GroupInfo.of(group, launch), ovirt_id, name, resume=True,
                                       token=inst.instance_token),
                        name=f"resume:{name}")

    # ------------------------------------------------------------------
    # Lifecycle hooks, notifications, activities
    # ------------------------------------------------------------------

    async def process_lifecycle_actions(self):
        """
        Every cycle: open actions whose timeout ran out get their hook's default result; an
        instance whose actions are all completed leaves Pending:Wait / Terminating:Wait
        """
        now = self.clock()
        async with get_db() as db:
            for action in await lc.expire_actions(db, now):
                logger.warning(f"[lifecycle] Action of hook {action.lifecycle_hook_name} for VM {action.instance_id} "
                               f"timed out: {action.result}")
            waiting = await lc.waiting_instances(db)
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)} if waiting else {}

        for inst, actions in waiting:
            results = [a.result for a in actions]
            abandoned = lifecycle.ABANDON in results
            if None in results and not abandoned:
                continue
            group = groups.get(str(inst.autoscaling_group_id))
            if group is None:
                continue
            ovirt_id = str(inst.instance_id)
            name = await self._vm_name(inst, group.naming_template)
            ctx = f"[{group.name}:{name}]"
            hooks = ", ".join(f"{a.lifecycle_hook_name}={a.result}" for a in actions)
            if inst.lifecycle_state == lifecycle.PENDING_WAIT:
                if abandoned:
                    await self._abandon_launch(group, inst, name, f"Launching lifecycle hooks: {hooks}")
                elif await self._uses_pools(group.id):
                    logger.info(f"{ctx} Launching lifecycle hooks completed ({hooks}), registering the instance "
                                f"in the load balancer pools")
                    self._spawn_enter_service(group, ovirt_id, name)
                else:
                    logger.info(f"{ctx} Launching lifecycle hooks completed ({hooks}), the instance is in service")
                    await self._mark_in_service(ovirt_id, ctx, GroupInfo.of(group), name)
            else:
                async with get_db() as db:
                    await lc.cancel_actions(db, ovirt_id, now, by="abandoned")
                    moved = await set_lifecycle_state(db, ovirt_id, lifecycle.TERMINATING_PROCEED,
                                                      [lifecycle.TERMINATING_WAIT])
                if moved:
                    logger.info(f"{ctx} Terminating lifecycle hooks completed ({hooks}), terminating")

    @staticmethod
    async def _uses_pools(group_id) -> bool:
        async with get_db() as db:
            return any(a.state == lb_crud.ADDED for a in await lb_crud.list_attachments(db, group_id))

    def on_lifecycle_action_completed(self):
        """An action was completed via the API: the active controller goes on right away"""
        if self.is_leader:
            self._spawn_once("lifecycle", self.process_lifecycle_actions)

    async def _abandon_launch(self, group, inst, name: str, reason: str):
        """ABANDON of a launching hook: the VM is deleted right away and the group launches another one"""
        ovirt_id = str(inst.instance_id)
        logger.warning(f"[{group.name}:{name}] {reason}: the launch is abandoned, deleting the VM")
        telemetry.FAILURES.inc(group=group.name, operation=telemetry.LAUNCH)
        async with get_db() as db:
            await request_instance_termination(db, ovirt_id, "immediate", False, now=self.clock())
            await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_LAUNCH, lifecycle.FAILED, self.clock(), reason)
        await self._notify_group(str(group.id), group.name, lifecycle.LAUNCH_ERROR, ovirt_id, name,
                                 f"Launching a new VM: {name}", None, lifecycle.FAILED, reason)
        self.terminate_instance(ovirt_id)

    async def _start_terminating_hooks(self, group, inst, name: str) -> bool:
        """Terminating -> Terminating:Wait with an action for every terminating hook; False without hooks"""
        async with get_db() as db:
            hooks = await lc.list_hooks(db, group.id, lifecycle.TERMINATING_TRANSITION)
            if not hooks:
                return False
            actions = await lc.start_actions(db, inst, hooks, lifecycle.TERMINATING_TRANSITION, self.clock(),
                                             lifecycle.TERMINATING_WAIT, [lifecycle.TERMINATING])
        if not actions:
            return True
        logger.info(f"[{group.name}:{name}] Waiting for lifecycle hook(s) {', '.join(h.name for h in hooks)} "
                    f"(Terminating:Wait)")
        ips = []
        try:
            _, ip = await self.ovirt.get_vm_name_and_ip(str(inst.instance_id))
            ips = [ip] if ip else []
        except Exception as e:
            logger.debug(f"[{group.name}:{name}] No address for the lifecycle message: {e}")
        launch = self._launch.get(str(group.id))
        tags = instance_tags(launch.tags if launch else None, group.tags)
        await self._send_action_messages(str(group.id), group.name, tags, str(inst.instance_id), name, ips, actions)
        return True

    async def _send_action_messages(self, group_id: str, group_name: str, tags: dict, ovirt_id: str,
                                    vm_name: str | None, ips: list[str], actions, instance_token: str | None = None):
        """The message of every action to the target of its hook; a hook without target waits for the API"""
        async with get_db() as db:
            for action in actions:
                hook = await lc.get_hook(db, action.lifecycle_hook_id) if action.lifecycle_hook_id else None
                target = await lc.get_target(db, hook.notification_target_id) if hook and \
                    hook.notification_target_id else None
                if target is None:
                    continue
                message = messages.lifecycle_action(
                    self.clock(), group_name=group_name, group_id=group_id, hook_name=hook.name,
                    metadata=hook.notification_metadata, transition=action.transition, token=action.token,
                    instance_id=ovirt_id, vm_name=vm_name, ips=ips, tags=tags, api_url=config.public_api_url(),
                    heartbeat_timeout=hook.heartbeat_timeout, expires_at=action.expires_at,
                    instance_token=instance_token,
                )
                self.dispatcher.send(Target.of(target), message, group=group_name,
                                     on_delivered=self._notified(action.id))

    def _notified(self, action_id):
        async def record():
            async with get_db() as db:
                await lc.mark_notified(db, action_id, self.clock())
        return record

    async def resend_lifecycle_messages(self):
        """After a restart / a new leader: messages of open actions that were not delivered"""
        async with get_db() as db:
            actions = await lc.unnotified_actions(db)
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)} if actions else {}
            instances = {}
            for action in actions:
                instances[str(action.instance_id)] = await get_instance(db, action.instance_id)
        for action in actions:
            group, inst = groups.get(str(action.autoscaling_group_id)), instances.get(str(action.instance_id))
            if group is None or inst is None:
                continue
            name = await self._vm_name(inst, group.naming_template)
            logger.info(f"[{group.name}:{name}] Resending the message of lifecycle hook {action.lifecycle_hook_name}")
            await self._send_action_messages(str(group.id), group.name, dict(group.tags or {}), str(inst.instance_id),
                                             name, [], [action], inst.instance_token)

    async def _notify_group(self, group_id: str, group_name: str, event: str, ovirt_id: str | None,
                            vm_name: str | None, description: str, cause: str | None, status: str,
                            status_message: str | None = None, started_at: datetime | None = None):
        """An activity event to the targets the group sends it to"""
        try:
            async with get_db() as db:
                targets = await lc.targets_for_event(db, group_id, event)
        except Exception as e:
            logger.error(f"[{group_name}] Could not read the notifications of the group: {e}")
            return
        if not targets:
            return
        now = self.clock()
        message = messages.activity(
            now, event, group_name=group_name, group_id=group_id, activity_id=None, instance_id=ovirt_id,
            vm_name=vm_name, description=description, cause=cause, status=status, status_message=status_message,
            started_at=started_at or now, ended_at=None if status == lifecycle.IN_PROGRESS else now,
        )
        for target in targets:
            self.dispatcher.send(Target.of(target), message, group=group_name)

    async def _send_warning(self, group_id: str, group_name: str, ovirt_id: str, vm_name: str | None,
                            termination_time: datetime | None, cancelled: bool = False):
        event = lifecycle.TERMINATION_WARNING_CANCELLED if cancelled else lifecycle.TERMINATION_WARNING
        try:
            async with get_db() as db:
                targets = await lc.targets_for_event(db, group_id, event)
        except Exception as e:
            logger.error(f"[{group_name}] Could not read the notifications of the group: {e}")
            return
        message = messages.termination_warning(self.clock(), group_name=group_name, group_id=group_id,
                                               instance_id=ovirt_id, vm_name=vm_name,
                                               termination_time=termination_time, cancelled=cancelled)
        for target in targets:
            self.dispatcher.send(Target.of(target), message, group=group_name)

    async def _record_activity(self, group_id: str, group_name: str, activity: str, description: str,
                               ovirt_id: str | None, vm_name: str | None, *, cause: str | None = None,
                               status: str = lifecycle.IN_PROGRESS, status_message: str | None = None,
                               event: str | None = None):
        """A scaling activity, and its event to the group's targets"""
        try:
            async with get_db() as db:
                await lc.add_activity(db, group_id, activity, description, self.clock(), instance_id=ovirt_id,
                                      cause=cause, status=status, status_message=status_message)
        except Exception as e:
            logger.error(f"[{group_name}] Could not record the activity '{description}': {e}")
        if event:
            await self._notify_group(group_id, group_name, event, ovirt_id, vm_name, description, cause, status,
                                     status_message)

    async def _start_termination(self, group, inst, name: str, cause: str):
        """The terminate activity of an instance leaving the group, and its termination warning"""
        ovirt_id = str(inst.instance_id)
        async with get_db() as db:
            fresh = await get_instance(db, ovirt_id)
            if fresh is None or await lc.activity_in_progress(db, ovirt_id, lifecycle.ACTIVITY_TERMINATE):
                return
            await lc.add_activity(db, group.id, lifecycle.ACTIVITY_TERMINATE, f"Terminating VM: {name}", self.clock(),
                                  instance_id=ovirt_id, cause=cause)
        if fresh.lifecycle_state == lifecycle.TERMINATION_NOTICE:
            logger.info(f"[{group.name}:{name}] Termination notice until {fresh.termination_time.isoformat()}")
            await self._send_warning(str(group.id), group.name, ovirt_id, name, fresh.termination_time)

    async def purge_activities(self):
        before = self.clock() - timedelta(days=config.ACTIVITY_RETENTION_DAYS)
        async with get_db() as db:
            removed = await lc.purge_activities(db, before)
        if removed:
            logger.info(f"[cleanup] Removed {removed} scaling activities older than {config.ACTIVITY_RETENTION_DAYS} days")

    # ------------------------------------------------------------------
    # Scale in: drain -> wait until idle -> delete
    # ------------------------------------------------------------------

    async def _start_drain(self, db, group, state: GroupState, amount: int, metric_name: str) -> int:
        """
        Phase 1: instances that are not in service yet go first, and right away: they do no work
        so far. Then pick removable instances in service (an older launch template version first,
        then the lowest load, then the oldest) and mark them 'terminating': the termination
        notice of the group, or the termination right away. Instances protected from scale in
        are kept (a client protects what it must not lose, e.g. a node with local volumes).
        Returns the number of instances taken out of service.
        """
        cause = (f"An instance was taken out of service in response to a difference between desired and actual "
                 f"capacity, shrinking the capacity from {state.serving_count} to "
                 f"{state.serving_count - amount}")
        launching = policy.launching_order(
            [i for i in state.launching if i.replacement_of is None and not i.protected_from_scale_in],
            self._launch.get(str(group.id)))
        cancelled = await self._cancel_launches(group, launching[:amount], cause)
        amount -= cancelled
        if amount > 0 and state.in_flight:
            # VMs being created that have no row yet: the next cycle can cancel them
            logger.info(f"[{group.name}] {state.in_flight} instance(s) are just being created, they are removed first")
            amount -= state.in_flight
        if amount <= 0:
            return cancelled

        candidates = [i for i in state.provisioned if str(i.instance_id) not in self._deleting]
        protected = [i for i in candidates if i.protected_from_scale_in]
        candidates = [i for i in candidates if not i.protected_from_scale_in]
        if not candidates:
            if protected:
                logger.warning(f"[{group.name}] Scale in postponed: {len(protected)} instance(s) are protected "
                               f"from scale in")
                self.notifier.send_warning(
                    f"[{group.name}] Scale in postponed: the instances are protected from scale in",
                    throttle_key=f"{group.id}:protected"
                )
            else:
                logger.warning(f"[{group.name}] No provisioned instances available to drain")
            return cancelled

        names = await self._vm_names(candidates, group.naming_template)
        loads = await self.metrics.get_instance_loads(
            group.name, {str(i.instance_id): names[str(i.instance_id)] for i in candidates}, metric_name
        )

        notice = getattr(group, "termination_notice_seconds", 0) or 0
        drained = 0
        for inst in policy.drain_order(candidates, loads, self._launch.get(str(group.id))):
            if drained >= amount:
                break
            iid = str(inst.instance_id)
            hostname = names[iid]
            termination_time = self.clock() + timedelta(seconds=notice) if notice else None
            if iid in self._deleting or not await mark_instance_draining(db, iid, termination_time):
                continue  # removed via API meanwhile (it stays out of service)
            drained += 1
            logger.info(
                f"[{group.name}] Instance {hostname} marked as 'terminating' "
                f"(load={loads.get(iid, 0.0):.1f}%), "
                + (f"termination notice of {notice}s" if notice else "it is deleted once idle")
            )
            # an event per instance: each is linked to its VM
            self.notifier.send_info(f"[{group.name}] Started graceful drain of {hostname}; it is removed once drained",
                                    vm_id=iid)
            await self._start_termination(group, inst, hostname, cause)

        if drained:
            self.notifier.reset(f"{group.id}:busy")
            self.notifier.reset(f"{group.id}:protected")
        return cancelled + drained

    async def _cancel_launches(self, group, instances: list, cause: str) -> int:
        """
        Delete instances that have not been in service yet, right away: no termination notice and
        no terminating hooks, their open launching actions are abandoned. The number of them.
        """
        cancelled = 0
        for inst in instances:
            iid = str(inst.instance_id)
            if iid in self._deleting:
                continue
            async with get_db() as db:
                if not await cancel_instance_launch(db, iid, self.clock()):
                    continue  # in service, failed or removed via the API meanwhile
                await lc.finish_activity(db, iid, lifecycle.ACTIVITY_LAUNCH, lifecycle.CANCELLED, self.clock(), cause)
            cancelled += 1
            hostname = await self._vm_name(inst, group.naming_template)
            logger.info(f"[{group.name}:{hostname}] The launch is cancelled, deleting the VM: {cause}")
            self._spawn_delete(group.name, iid, hostname, reason=cause,
                               notify=f"[{group.name}] Removed instance {hostname}, which was not in service yet",
                               group_id=str(group.id))
        return cancelled

    async def _undrain(self, db, group, draining: list, needed: int) -> int:
        """
        Capacity is needed again: return instances in their termination notice to service
        instead of creating VMs. Removals requested via API, terminations that have started
        and replacements (unhealthy, instance refresh, maximum lifetime) are never cancelled.
        """
        restored = 0
        for inst in draining:
            if restored >= needed:
                break
            iid = str(inst.instance_id)
            if (iid in self._deleting or inst.termination_requested or inst.health_status == lifecycle.UNHEALTHY
                    or inst.rebalance_recommended_at is not None
                    or inst.lifecycle_state != lifecycle.TERMINATION_NOTICE):
                continue
            hostname = await self._vm_name(inst, group.naming_template)
            if iid in self._deleting or not await cancel_instance_drain(db, iid):
                continue  # deleted or removal requested via API meanwhile
            restored += 1
            logger.info(f"[{group.name}] Termination of {hostname} cancelled, instance is serving again")
            self.notifier.send_info(f"[{group.name}] Drain cancelled for {hostname}: capacity is needed", vm_id=iid)
            async with get_db() as session:
                await lc.finish_activity(session, iid, lifecycle.ACTIVITY_TERMINATE, lifecycle.CANCELLED, self.clock(),
                                         "The group needs the capacity again")
            await self._send_warning(str(group.id), group.name, iid, hostname, None, cancelled=True)
        return restored

    async def _advance_termination(self, group, inst, name: str) -> bool:
        """
        InService:TerminationNotice (once its time has come) -> Terminating -> its load balancer
        members drain (no new connections for the deregistration delay) -> the terminating
        hooks (Terminating:Wait) or Terminating:Proceed. True when the instance is in
        Terminating:Proceed: it is drained and deleted now.
        """
        iid = str(inst.instance_id)
        state = inst.lifecycle_state
        if state == lifecycle.TERMINATION_NOTICE:
            if inst.termination_time is not None and inst.termination_time > self.clock():
                return False
            async with get_db() as db:
                if not await set_lifecycle_state(db, iid, lifecycle.TERMINATING, [lifecycle.TERMINATION_NOTICE]):
                    return False
            logger.info(f"[{group.name}:{name}] Termination notice over, terminating")
            state = lifecycle.TERMINATING
        if state == lifecycle.TERMINATING_WAIT:
            return False
        if state != lifecycle.TERMINATING_PROCEED:
            if state != lifecycle.TERMINATING:
                async with get_db() as db:
                    await set_lifecycle_state(db, iid, lifecycle.TERMINATING, [state])
            if not await self.lb.drain(group.id, iid):
                logger.debug(f"[{group.name}:{name}] Draining its load balancer members")
                return False
            if await self._start_terminating_hooks(group, inst, name):
                return False
            async with get_db() as db:
                if not await set_lifecycle_state(db, iid, lifecycle.TERMINATING_PROCEED, [lifecycle.TERMINATING]):
                    return False
        return True

    async def _reap_drained(self, group, draining: list):
        """
        Phase 2 (every cycle): advance the termination of draining instances (notice, hooks),
        then delete those in Terminating:Proceed right away. What a client has to do before
        an instance goes (drain a Kubernetes node, ...) it does in a terminating hook.
        Immediate removals requested via API are deleted by _schedule_requested_terminations.
        """
        pending = [
            i for i in draining
            if str(i.instance_id) not in self._deleting and i.termination_requested != IMMEDIATE
        ]
        if not pending:
            return

        names = await self._vm_names(pending, group.naming_template)
        for inst in pending:
            iid = str(inst.instance_id)
            hostname = names[iid]
            if not await self._advance_termination(group, inst, hostname):
                continue
            logger.info(f"[{group.name}] Drained instance {hostname} is done, deleting")
            if inst.termination_requested:
                self._spawn_delete(group.name, iid, hostname, reason="drained, requested via API",
                                   notify=f"[{group.name}] Removed instance {hostname} (requested via API)",
                                   group_id=str(group.id))
            else:
                self._spawn_delete(group.name, iid, hostname, reason="drained",
                                   notify=f"[{group.name}] Terminated drained instance {hostname}",
                                   group_id=str(group.id))

    def _claim(self, ovirt_id: str) -> bool:
        """Reserve an instance for deletion; False if it is already being deleted"""
        if ovirt_id in self._deleting:
            return False
        self._deleting.add(ovirt_id)
        return True

    async def _own_disks(self, ovirt_id: str) -> OwnDisks:
        """The disks deleted with the VM of an instance: the ones it was created with (ovirt.OwnDisks)"""
        async with get_db() as db:
            inst = await get_instance(db, ovirt_id)
            if inst is None:
                return OwnDisks()
            if inst.disk_ids is not None:
                return OwnDisks(ids=frozenset(str(d) for d in inst.disk_ids))
            # created before the disks were recorded: the ones named like the disks of its template
            version = None
            if inst.launch_template_id is not None and inst.launch_template_version is not None:
                version = await get_launch_template_version(db, inst.launch_template_id, inst.launch_template_version)
            return OwnDisks(template_id=str(version.template_id) if version is not None else None)

    def _spawn_delete(self, group_name: str, ovirt_id: str, hostname: str, reason: str,
                      notify: str | None = None, warn: bool = False, group_id: str | None = None,
                      gone: bool = False) -> bool:
        if not self._claim(ovirt_id):
            return False
        self._spawn(
            self._delete_claimed(group_name, ovirt_id, hostname, reason, notify, warn, group_id=group_id, gone=gone),
            name=f"delete:{hostname}"
        )
        return True

    async def _delete_claimed(self, group_name: str, ovirt_id: str, hostname: str, reason: str,
                              notify: str | None = None, warn: bool = False, group_id: str | None = None,
                              gone: bool = False) -> bool:
        """
        Delete a claimed instance: VM in oVirt, what the engine left of its disks, then its DB
        row, which names them. Releases the claim. The terminate activity ends (or is recorded),
        and the group's targets get TERMINATE / TERMINATE_ERROR: also after a removal that skipped
        the terminating hooks (force, unhealthy, gone VM), so a client can clean up after the
        instance (a Kubernetes Node object, ...). `gone`: the VM was not found, no VM is deleted.
        """
        ctx = f"[{group_name}:{hostname}]"
        try:
            await self._stop_bring_up(ovirt_id)
            try:
                own = await self._own_disks(ovirt_id)
            except Exception as e:
                telemetry.FAILURES.inc(group=group_name, operation=telemetry.DELETE)
                logger.error(f"{ctx} Could not read the disks the VM was created with, will retry later: {e}")
                return False
            detached = self._detached.setdefault(ovirt_id, [])
            if gone:
                async with get_db() as db:
                    await mark_instance_gone(db, ovirt_id, self.clock())
            vm_deleted = gone or await self.ovirt.destroy_vm(ovirt_id, ctx, own, detached)
            if vm_deleted:
                # its replacement does not wait for the disks; the next attempts keep the reason
                reason = self._vm_gone.setdefault(ovirt_id, reason)
            if vm_deleted and group_id:
                try:
                    if not await self.lb.deregister(group_id, ovirt_id):
                        logger.warning(f"{ctx} Some load balancer members are left, the next cycle deletes them")
                except Exception as e:
                    logger.warning(f"{ctx} Could not delete the load balancer members, the next cycle does: {e}")
            if not vm_deleted or not await self.ovirt.delete_own_disks(ovirt_id, ctx, own):
                telemetry.FAILURES.inc(group=group_name, operation=telemetry.DELETE)
                logger.error(f"{ctx} {'Disk' if vm_deleted else 'VM'} deletion failed, will retry later")
                error = self.ovirt.delete_errors.pop(ovirt_id, None) or "see the log of the service"
                if vm_deleted:
                    # not linked to the VM, which is gone
                    self.notifier.send_warning(f"[{group_name}] VM {hostname} is deleted, but not its disks, the "
                                               f"service retries: {error}", throttle_key=f"{ovirt_id}:disks")
                else:
                    self.notifier.send_warning(f"[{group_name}] VM {hostname} could not be deleted, the service "
                                               f"retries: {error}", vm_id=ovirt_id, throttle_key=f"{ovirt_id}:delete")
                if group_id and ovirt_id not in self._terminate_errors:
                    self._terminate_errors.add(ovirt_id)
                    what = "The disks of the VM" if vm_deleted else "The VM"
                    await self._notify_group(group_id, group_name, lifecycle.TERMINATE_ERROR, ovirt_id, hostname,
                                             f"Terminating VM: {hostname}", reason, lifecycle.FAILED,
                                             f"{what} could not be deleted, retrying")
                return False
            kept = detached_disks_message(self._detached.pop(ovirt_id, []))
            async with get_db() as db:
                await delete_instance(db, ovirt_id)
                if group_id:
                    now = self.clock()
                    if not await lc.finish_activity(db, ovirt_id, lifecycle.ACTIVITY_TERMINATE, lifecycle.SUCCESSFUL,
                                                    now, status_message=kept):
                        await lc.add_activity(db, group_id, lifecycle.ACTIVITY_TERMINATE,
                                              f"Terminating VM: {hostname}", now, instance_id=ovirt_id,
                                              cause=reason, status=lifecycle.SUCCESSFUL, status_message=kept)
            self._vm_gone.pop(ovirt_id, None)
            self._terminate_errors.discard(ovirt_id)
            self.notifier.reset(f"{ovirt_id}:delete")
            self.notifier.reset(f"{ovirt_id}:disks")
            self.ovirt.forget(ovirt_id)
            if not gone:
                telemetry.ACTIONS.inc(group=group_name, action="instance_deleted")
            logger.info(f"{ctx} Removed ({reason})")
            if kept:
                # the event of the administrator names the disks that are left in oVirt
                notify = f"{notify or f'[{group_name}] Instance {hostname} deleted'}. {kept}"
            if notify:
                (self.notifier.send_warning if warn else self.notifier.send_info)(notify)
            if group_id:
                await self._notify_group(group_id, group_name, lifecycle.TERMINATE, ovirt_id, hostname,
                                         f"Terminating VM: {hostname}", reason, lifecycle.SUCCESSFUL)
            return True
        finally:
            self._deleting.discard(ovirt_id)

    # Removal requested via API (DELETE /instances/{id}). The request is stored with the
    # instance (termination_requested) by any API instance; only the active controller deletes
    # VMs: 'drain' ones in _reap_drained once drained, 'immediate' ones right away.

    async def on_termination_requested(self, inst, group):
        """
        Called by the API once the request is stored: the terminate activity starts (with the
        termination warning of an instance in service); the active controller starts an
        immediate deletion right away. A graceful one goes on in _reap_drained.
        """
        hostname = None
        if group is not None:
            hostname = await self._vm_name(inst, group.naming_template)
            force = " (force)" if inst.termination_requested == IMMEDIATE else ""
            try:
                await self._start_termination(group, inst, hostname, f"Removal requested via the API{force}")
            except Exception as e:
                logger.error(f"[api] Could not record the termination of {hostname}: {e}")
        if inst.termination_requested == IMMEDIATE:
            self.terminate_instance(str(inst.instance_id))

    async def _schedule_requested_terminations(self):
        """Immediate removals requested via API (on a standby, before a restart, after a failed deletion)"""
        async with get_db() as db:
            instances = await get_immediate_terminations(db)
        for inst in instances:
            self.terminate_instance(str(inst.instance_id))

    def terminate_instance(self, ovirt_id: str) -> bool:
        """Delete the instance right away, without waiting for its jobs (active controller only)"""
        if not (self.is_leader and self._claim(ovirt_id)):
            return False
        self._spawn(self._terminate_claimed(ovirt_id), name=f"terminate:{ovirt_id}")
        return True

    async def _terminate_claimed(self, ovirt_id: str):
        try:
            async with get_db() as db:
                inst = await get_instance(db, ovirt_id)
                group = await get_autoscaling_group(db, inst.autoscaling_group_id) if inst and inst.autoscaling_group_id else None
            group_name = group.name if group else "unassigned"
            hostname = await self._vm_name(inst, group.naming_template) if (inst and group) else ovirt_id
        except BaseException:
            self._deleting.discard(ovirt_id)
            raise
        await self._delete_claimed(group_name, ovirt_id, hostname, reason="deleted via API",
                                   notify=f"[{group_name}] Instance {hostname} deleted via API",
                                   group_id=str(group.id) if group else None)

    # ------------------------------------------------------------------
    # Group deletion and garbage collection
    # ------------------------------------------------------------------

    async def delete_group(self, group_id: str):
        """Remove all instances of a group marked for deletion, then the group itself"""
        evaluation = self._keyed_tasks.get(f"eval:{group_id}")
        if evaluation is not None and not evaluation.done():
            await asyncio.wait([evaluation])

        async with get_db() as db:
            group = await get_autoscaling_group(db, group_id)
            if group is None:
                return
            instances = await get_instances_by_group(db, group_id)

        if instances:
            logger.info(f"[{group.name}] Group marked for deletion: removing {len(instances)} instance(s)")
            names = await self._vm_names(instances, group.naming_template)
            deletions = [
                self._delete_claimed(group.name, iid, names[iid], reason="group deleted", group_id=str(group.id))
                for iid in names if self._claim(iid)
            ]
            await asyncio.gather(*deletions, return_exceptions=True)

        if self._creating.get(group_id) or group_id in self._replacing.values():
            logger.info(f"[{group.name}] Waiting for VM creations in progress before deleting the group")
            return

        async with get_db() as db:
            remaining = await get_instances_by_group(db, group_id)
            if remaining:
                logger.warning(f"[{group.name}] {len(remaining)} instance(s) still present, retrying next cycle")
                return
            await finalize_autoscaling_group_deletion(db, group_id)

        logger.info(f"[{group.name}] Autoscaling group deleted")
        self.notifier.send_info(f"[{group.name}] Autoscaling group deleted")
        self._creating.pop(group_id, None)
        self._launch.pop(group_id, None)
        self._group_profiles.pop(group_id, None)
        self._health_checked.pop(group_id, None)
        self._held.discard(group_id)
        self.lb.forget(group_id)
        try:
            await self.networks.remove_unused()
        except Exception as e:
            logger.warning(f"[{group.name}] vNIC profiles of the group not removed yet: {e}")
        try:
            await self.affinity.remove_unused()
        except Exception as e:
            logger.warning(f"[{group.name}] Affinity group of the group not removed yet: {e}")

    async def check_networks(self):
        """
        The ports of the VMs of every group have its security groups (changed at the provider
        by hand, say), and the vNIC profiles and affinity groups no VM of a group uses any more
        are removed
        """
        async with get_db() as db:
            groups = [g for g in await list_autoscaling_groups(db) if not g.marked_for_deletion]
        for group in groups:
            if not getattr(group, "network_interfaces", None):
                continue
            try:
                async with get_db() as db:
                    instances = await get_instances_by_group(db, group.id)
                await self.networks.sync_ports(group, instances, force=True)
            except Exception as e:
                logger.warning(f"[{group.name}] Security groups of the ports not checked: {e}")
        try:
            await self.networks.remove_unused()
        except Exception as e:
            logger.warning(f"[networks] vNIC profiles not removed: {e}")
        try:
            await self.affinity.remove_unused()
        except Exception as e:
            logger.warning(f"[affinity] Affinity groups not removed: {e}")

    async def cleanup_failed_instances(self):
        """
        Garbage collector for failed/stuck instances.
        Removes from oVirt+DB, does NOT adjust desired_capacity —
        reconcile loop handles that by comparing serving vs desired.

        Targets:
          - status='failed' older than FAILED_INSTANCE_CLEANUP_MINUTES
          - provisioned=False (not failed/terminating) older than PROVISION_HARD_TIMEOUT_MINUTES
        """
        async with get_db() as db:
            stuck = await get_stuck_instances(
                db, config.FAILED_INSTANCE_CLEANUP_MINUTES, config.PROVISION_HARD_TIMEOUT_MINUTES
            )
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)}

        if not stuck:
            logger.debug("[watchdog] No failed instances to clean up")
            return

        logger.info(f"[watchdog] Cleaning up {len(stuck)} failed/stuck instances")
        for inst in stuck:
            iid = str(inst.instance_id)
            group = groups.get(str(inst.autoscaling_group_id))
            group_name = group.name if group else "unknown"
            hostname = await self._vm_name(inst, group.naming_template) if group else iid
            logger.warning(
                f"[watchdog] [{group_name}:{hostname}] Removing: "
                f"status={inst.status}, provisioned={inst.provisioned}"
            )
            self._spawn_delete(
                group_name, iid, hostname, reason="failed provisioning",
                notify=f"[{group_name}] Cleaned up failed instance {hostname}", warn=True,
                group_id=str(group.id) if group else None
            )

    async def cleanup_orphaned_instances(self):
        """
        Remove instances from DB that don't exist in oVirt
        Prevents DB-oVirt desync issues
        """
        logger.info("[cleanup] Checking for orphaned instances in DB")
        async with get_db() as db:
            instances = await list_instances(db)
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)}

        orphaned = 0
        for inst in instances:
            iid = str(inst.instance_id)
            if iid in self._deleting:
                continue
            try:
                vm = await self.ovirt.get_vm(iid)
            except Exception as e:
                logger.error(f"[cleanup] Error checking instance {iid}: {e}")
                continue
            if vm is not None:
                continue

            group = groups.get(str(inst.autoscaling_group_id))
            hostname = new_instance_name(group.naming_template, inst.id) if group else None
            display = f"{hostname} ({group.name})" if group else iid
            logger.warning(f"[cleanup] Instance {display} not found in oVirt, removing from DB")
            # the terminating hooks are skipped: the client cleans up after the instance on TERMINATE
            if self._spawn_delete(group.name if group else "unknown", iid, hostname or iid, "The VM is gone from oVirt",
                                  group_id=str(group.id) if group else None, gone=True):
                orphaned += 1

        if orphaned:
            logger.info(f"[cleanup] Cleaned up {orphaned} orphaned instances")
        else:
            logger.debug("[cleanup] No orphaned instances found")

    # ------------------------------------------------------------------
    # Health and metrics
    # ------------------------------------------------------------------

    def _record_stats(self, group, state: GroupState, capacity_limit: int):
        # those waiting for a host have a state of their own: they are not stuck
        launching = [i.created_at for i in state.launching if i.created_at is not None and not i.placement_reason]
        self.group_stats[str(group.id)] = {
            "name": group.name,
            "desired": group.desired_capacity,
            "min": group.min_size,
            "max": group.max_size,
            "limit": capacity_limit,
            "instances": {
                "serving": state.serving_count,
                "provisioned": len(state.provisioned),
                "pending": state.pending_count,
                "draining": len(state.draining),
                "failed": len(state.failed),
                "unhealthy": sum(1 for i in state.provisioned if i.health_status == lifecycle.UNHEALTHY),
                "standby": sum(1 for i in state.instances if _status(i) == lifecycle.STANDBY_STATUS),
                "replacing": len(state.replacements) + state.replacing,
                "waiting_for_host": len(state.waiting),
            },
            "suspended": {p: lifecycle.suspension(group, p) is not None for p in lifecycle.PROCESSES},
            "oldest_launch": min(launching, default=None),
            "updated_at": time.time(),
        }
        if not policy.rules_apply(group.scaling_mode):
            self.policy_stats.pop(str(group.id), None)
        telemetry.touch_group(group.name)

    def _forget_stats(self, keep: set[str]):
        """Drop what /metrics shows of the groups whose ids are not in `keep`"""
        for stats in (self.group_stats, self.policy_stats, self.refresh_stats):
            for gid in [gid for gid in stats if gid not in keep]:
                del stats[gid]

    def health(self) -> dict:
        now = time.time()
        stale_after = max(3 * self.interval, 120)
        reference = self.last_loop_at if self.last_loop_at is not None else self.started_at
        main_alive = self._main_task is not None and not self._main_task.done()
        return {
            "healthy": main_alive and now - reference < stale_after,
            "leader": self.is_leader,
            "last_loop_seconds_ago": None if self.last_loop_at is None else round(now - self.last_loop_at, 1),
            "background_tasks": len(self._tasks),
        }

    def render_metrics(self) -> str:
        """Prometheus text exposition format; every metric is described in docs/monitoring.md"""
        gauge = telemetry.gauge
        groups = list(self.group_stats.items())
        now = self.clock()

        def of_groups(key: str) -> list:
            return [({"group": stats["name"]}, stats[key]) for _, stats in groups]

        policies = [
            ({"group": stats["name"], "policy": ev.rule.id, "metric": ev.rule.metric_name,
              "operator": ev.rule.comparison_operator}, ev)
            for gid, stats in groups for ev in self.policy_stats.get(gid, ())
        ]
        refreshes = [({"group": stats["name"], "status": self.refresh_stats[gid][0]}, self.refresh_stats[gid][1])
                     for gid, stats in groups if gid in self.refresh_stats]

        lines = [
            *gauge("build_info", "The version of the service, always 1", [({"version": __version__}, 1)]),
            *gauge("up", "Controller main loop is alive and recent", [({}, int(self.health()["healthy"]))]),
            *gauge("leader", "This instance holds the controller lease", [({}, int(self.is_leader))]),
            *gauge("last_loop_timestamp_seconds", "Last completed main loop iteration",
                   [({}, self.last_loop_at or 0)]),
            *gauge("background_tasks", "Running background tasks", [({}, len(self._tasks))]),

            *gauge("group_last_evaluation_timestamp_seconds", "Last evaluation of the group that got to its instances",
                   of_groups("updated_at")),
            *gauge("group_desired_capacity", "Desired capacity of the group", of_groups("desired")),
            *gauge("group_min_size", "min_size of the group", of_groups("min")),
            *gauge("group_max_size", "max_size of the group", of_groups("max")),
            *gauge("group_capacity_limit", "Instances the group can have: max_size, or fewer when the cluster "
                   "profile holds fewer", of_groups("limit")),
            *gauge("group_instances", "Instances of the group by state; the states overlap",
                   [({"group": stats["name"], "state": state}, count)
                    for _, stats in groups for state, count in stats["instances"].items()]),
            *gauge("group_suspended_processes", "The process of the group is suspended (suspend-processes)",
                   [({"group": stats["name"], "process": process}, int(suspended))
                    for _, stats in groups for process, suspended in stats["suspended"].items()]),
            *gauge("group_oldest_launch_age_seconds", "Age of the oldest VM that is not in service yet and does not "
                   "wait for a suitable host, 0 without one",
                   [({"group": stats["name"]},
                     max(0.0, (now - stats["oldest_launch"]).total_seconds()) if stats["oldest_launch"] else 0)
                    for _, stats in groups]),
            *gauge("group_refresh_progress_percent", "Progress of the active instance refresh, none without one",
                   refreshes),

            *gauge("policy_value", "The metric of the scaling policy at its last evaluation, none without data",
                   [(labels, ev.value) for labels, ev in policies]),
            *gauge("policy_threshold", "The threshold of the scaling policy",
                   [(labels, ev.threshold) for labels, ev in policies]),
            *gauge("policy_triggered", "The value is past the threshold", [(labels, int(ev.triggered))
                                                                           for labels, ev in policies]),
            *gauge("policy_has_data", "The metrics source had data for the policy", [(labels, int(ev.value is not None))
                                                                                     for labels, ev in policies]),
            *telemetry.render(),
        ]
        return "\n".join(lines) + "\n"
