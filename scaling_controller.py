import asyncio
import logging
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

import config
import scaling_policy as policy
from db.crud import (
    cancel_instance_drain,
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
    get_scaling_rules_by_autoscaling_group,
    get_stuck_instances,
    get_unprovisioned_instances,
    list_autoscaling_groups,
    list_instances,
    mark_instance_draining,
    set_instance_status,
    update_autoscaling_group,
    update_instance,
)
from db.database import get_db
from jenkins_monitor import JenkinsMonitor
from job_checker import JobChecker
from k8s_client import KubernetesClient, is_ready, share_after_removal
from metrics_service import MetricsAnalyzer
from notification_service import Notifier
from ovirt_client import OVirtClient, VmNotFound, new_instance_name, vm_status

logger = logging.getLogger(__name__)

FAILED = "failed"
TERMINATING = "terminating"

# Removal requested via API (Instance.termination_requested)
DRAIN = "drain"          # delete once it has no running jobs
IMMEDIATE = "immediate"  # delete right away


def _status(inst) -> str:
    return (inst.status or "").lower()


@dataclass
class GroupState:
    """Instances of a group split by lifecycle state"""
    instances: list
    in_flight: int = 0  # creations scheduled whose DB row does not exist yet

    @property
    def failed(self) -> list:
        return [i for i in self.instances if _status(i) == FAILED]

    @property
    def draining(self) -> list:
        return [i for i in self.instances if _status(i) == TERMINATING]

    @property
    def serving(self) -> list:
        return [i for i in self.instances if _status(i) not in (FAILED, TERMINATING)]

    @property
    def provisioned(self) -> list:
        return [i for i in self.serving if i.provisioned]

    @property
    def serving_count(self) -> int:
        return len(self.serving) + self.in_flight

    @property
    def pending_count(self) -> int:
        return self.serving_count - len(self.provisioned)


@dataclass(frozen=True)
class GroupInfo:
    """Plain copy of the group fields background tasks need (no ORM objects across sessions)"""
    id: str
    name: str
    template_id: str
    naming_template: str
    ansible_role: str
    kubernetes_node: bool = False
    vm_cpu: int | None = None
    vm_ram: int | None = None

    @classmethod
    def of(cls, group) -> "GroupInfo":
        return cls(str(group.id), group.name, str(group.template_id), group.naming_template, group.ansible_role,
                   bool(group.kubernetes_node), group.vm_cpu, group.vm_ram)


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
        self.k8s = KubernetesClient()
        self.metrics = MetricsAnalyzer(kubernetes=self.k8s)
        self.notifier = Notifier(self.ovirt, origin="Scaling Controller")
        self.jenkins_monitor = JenkinsMonitor()
        self.job_checker = JobChecker()

        self._creating: defaultdict[str, int] = defaultdict(int)  # group id -> creations without DB row yet
        self._deleting: set[str] = set()                           # oVirt ids being deleted
        self._unreachable_since: dict[str, float] = {}             # draining oVirt id -> first failed job check
        self._drain_started: dict[str, float] = {}
        self._tasks: set[asyncio.Task] = set()                     # background tasks (kept referenced)
        self._keyed_tasks: dict[str, asyncio.Task] = {}            # at most one running task per key
        self._critical: set[asyncio.Future] = set()                # "VM created -> DB row written" sections
        self._main_task: asyncio.Task | None = None

        self._lock_engine = None
        self._leader_conn = None
        self._lost_leadership = False
        self.is_leader = False

        self.started_at = time.time()
        self.last_loop_at: float | None = None
        self.group_stats: dict[str, dict] = {}
        self.actions: Counter = Counter()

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
        missing = config.missing_recommended()
        if missing:
            logger.warning(f"[controller] Not configured: {', '.join(missing)} (needed for VM provisioning)")
        logger.info(f"[controller] Provisioning job: {config.JENKINS_URL} {config.JOB_NAME}")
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
        await self.job_checker.close()
        await self.metrics.close()
        await self.k8s.close()
        await self._release_leadership()
        await asyncio.to_thread(self.ovirt.close)
        logger.info("[controller] Stopped")

    async def _cancel_background_work(self):
        """Cancel evaluations, deletions, VM bring-ups and Jenkins monitors (resumed by the next leader)"""
        tasks = list(self._tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.jenkins_monitor.stop()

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
        if self._leader_conn is not None:
            try:
                await self._leader_conn.execute(text("SELECT 1"))
                await self._leader_conn.commit()
                return True
            except Exception as e:
                logger.error(f"[leader] Lost the connection holding the controller lock: {e}")
                await self._close_leader_conn()
                self._lost_leadership = True

        if self._lock_engine is None:
            # NullPool: closing the connection really ends the session and releases the lock
            self._lock_engine = create_async_engine(config.DATABASE_URL, poolclass=NullPool)

        conn = await self._lock_engine.connect()
        try:
            acquired = (await conn.execute(
                text("SELECT pg_try_advisory_lock(:key)"), {"key": config.LEADER_LOCK_ID}
            )).scalar()
            await conn.commit()
        except Exception:
            await conn.close()
            raise

        if acquired:
            self._leader_conn = conn
            self.is_leader = True
            self._lost_leadership = False
            logger.info("[leader] Acquired controller lock, this instance is active")
            return True

        await conn.close()
        if self._lost_leadership:
            # Another controller took over: stop acting on VMs, it resumes the work in progress
            logger.warning("[leader] Lock taken over by another controller, cancelling work in progress")
            self._lost_leadership = False
            await self._cancel_background_work()
        if self.is_leader or self.last_loop_at is None:
            logger.warning("[leader] Another controller holds the lock, staying on standby")
        self.is_leader = False
        return False

    async def _close_leader_conn(self):
        conn, self._leader_conn = self._leader_conn, None
        self.is_leader = False
        if conn is not None:
            try:
                await conn.close()
            except Exception:
                pass

    async def _release_leadership(self):
        if self._leader_conn is not None:
            try:
                await self._leader_conn.execute(
                    text("SELECT pg_advisory_unlock(:key)"), {"key": config.LEADER_LOCK_ID}
                )
                await self._leader_conn.commit()
            except Exception:
                pass
        await self._close_leader_conn()
        if self._lock_engine is not None:
            await self._lock_engine.dispose()
            self._lock_engine = None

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
                        recovered = True

                    await self._schedule_groups()
                    await self._schedule_requested_terminations()

                    if loop.time() >= next_cleanup:
                        self._spawn_once("cleanup:orphans", self.cleanup_orphaned_instances)
                        next_cleanup = loop.time() + config.ORPHAN_CLEANUP_INTERVAL

                    if loop.time() >= next_watchdog:
                        self._spawn_once("cleanup:failed", self.cleanup_failed_instances)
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

        existing = {str(g.id) for g in groups}
        for gid in list(self.group_stats):
            if gid not in existing:
                del self.group_stats[gid]

    # ------------------------------------------------------------------
    # Group evaluation
    # ------------------------------------------------------------------

    @staticmethod
    async def _end_read(db):
        """
        End the read transaction: the session gives its connection back to the pool
        instead of holding it while we wait for oVirt, Prometheus or Jenkins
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
        return GroupState(instances, self._creating.get(str(group.id), 0))

    async def _set_desired(self, db, group, desired: int):
        await update_autoscaling_group(db, group.id, {"desired_capacity": desired})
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
                logger.exception(f"[{group.name}] Exception in evaluate_and_scale: {e}")

    async def _evaluate(self, db, group):
        """
        One reconciliation cycle:
          1. keep desired_capacity inside min/max and the cluster profile
          2. when more capacity is needed, cancel drains in progress first
          3. delete drained instances that have become idle
          4. create / drain instances so that serving instances == desired_capacity
          5. evaluate scaling rules (they change desired_capacity)
        """
        logger.info(f"[{group.name}] Starting evaluate_and_scale")

        state = await self._state(db, group)
        if group.marked_for_deletion:
            return
        profile = await get_cluster_configuration_profile(db, group.cluster_configuration_profile_id)
        await self._end_read(db)
        specs = await self.ovirt.get_template_specs(group.template_id)
        vm_cpu, vm_ram_gb = policy.vm_size(specs, group.vm_cpu, group.vm_ram)
        profile_limit = None
        if profile:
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

        self._record_stats(group, state)
        logger.info(
            f"[{group.name}] Instances: serving={state.serving_count} "
            f"(provisioned={len(state.provisioned)}, pending={state.pending_count}), "
            f"draining={len(state.draining)}, failed={len(state.failed)}, desired={group.desired_capacity}"
        )

        if state.serving_count < group.desired_capacity:
            gap = group.desired_capacity - state.serving_count
            failed_count = len(state.failed)
            plan = policy.plan_scale_out(gap, failed_count, group.min_size, state.serving_count, group.desired_capacity)

            if plan.create:
                if gap <= failed_count:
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
            await self._start_drain(db, group, state, excess, metric_name=policy.load_metric(group.kubernetes_node))
            return

        await self._evaluate_rules(db, group, state, capacity_limit, profile_limit)

    async def _evaluate_rules(self, db, group, state: GroupState, capacity_limit: int, profile_limit: int | None):
        provisioned = state.provisioned
        if not provisioned:
            logger.info(f"[{group.name}] No provisioned instances yet, skipping scaling rules evaluation")
            return

        rules = await get_scaling_rules_by_autoscaling_group(db, group.id)
        await self._end_read(db)
        if not rules:
            logger.debug(f"[{group.name}] No scaling rules")
            return

        now = datetime.now(timezone.utc)
        names = await self._vm_names(provisioned, group.naming_template)
        evals = await self.metrics.analyze(group.name, rules, provisioned, names, now)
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
            if policy.is_request_metric(ev.rule.metric_name):
                mature = len(state.provisioned)
            else:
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
        self.actions[(group.name, "scale_up")] += 1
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

        if state.pending_count > 0:
            logger.info(f"[{group.name}] {label} blocked: {state.pending_count} instances still provisioning")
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
        share_limits = policy.request_share_limits(rules) if group.kubernetes_node else None
        drained = await self._start_drain(db, group, state, amount, decision.metric_name, share_limits)
        if drained:
            await self._set_desired(db, group, max(group.min_size, group.desired_capacity - drained))
            await create_or_update_autoscaling_timer(db, group.id, {"not_before_down": now + cooldown})
            self.actions[(group.name, "scale_down")] += 1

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
        if profile_limit is not None:
            # draining instances still use cluster resources
            count = min(count, profile_limit - state.serving_count - len(state.draining))

        if count <= 0:
            logger.info(f"[{group.name}] Cannot scale up (limit reached)")
            self.notifier.send_warning(
                f"[{group.name}] Cannot scale up (limit reached)", throttle_key=f"{group.id}:limit"
            )
            return 0

        info = GroupInfo.of(group)
        self._creating[info.id] += count
        for task_num in range(1, count + 1):
            self._spawn(self._create_instance(info, task_num), name=f"create:{group.name}")
        logger.info(f"[{group.name}] Scheduled {count} instance creation task(s)")
        return count

    async def _create_instance(self, info: GroupInfo, task_num: int):
        """Create the VM and its DB row, then bring it up and provision it"""
        # The DB id is chosen first, so the VM gets its final name right away (no rename)
        db_id = uuid.uuid4()
        name = new_instance_name(info.naming_template, db_id)

        # "VM created -> row written" is not interrupted by cancellation (shutdown, lost
        # leadership): a VM without a DB row would never be cleaned up
        creation = asyncio.ensure_future(self._create_vm_with_row(info, db_id, name, task_num))
        self._critical.add(creation)
        creation.add_done_callback(self._critical.discard)
        ovirt_id = await asyncio.shield(creation)

        if ovirt_id is not None:
            await self._bring_up(info, ovirt_id, name, resume=False)

    async def _create_vm_with_row(self, info: GroupInfo, db_id: uuid.UUID, name: str, task_num: int) -> str | None:
        """Returns the oVirt id, or None when nothing was created"""
        ctx = f"[{info.name}:{name}]"
        ovirt_id = None
        try:
            specs = await self.ovirt.get_template_specs(info.template_id)
            logger.info(f"{ctx} Task #{task_num}: creating VM")
            vm = await self.ovirt.create_vm(name, info.template_id, specs["cluster_id"], cpu=info.vm_cpu, ram_gb=info.vm_ram)
            ovirt_id = str(vm.id)
            async with get_db() as db:
                await create_instance(
                    db,
                    {
                        "instance_id": ovirt_id,
                        "status": str(vm.status),
                        "autoscaling_group_id": info.id,
                        "provisioned": False,
                    },
                    id=db_id
                )
            self.actions[(info.name, "instance_created")] += 1
            return ovirt_id
        except Exception as e:
            logger.exception(f"{ctx} Task #{task_num}: VM creation failed: {e}")
            if ovirt_id is not None:
                # The VM exists but has no DB row: remove it so it does not leak
                try:
                    await self.ovirt.destroy_vm(ovirt_id, ctx)
                except Exception as destroy_error:
                    logger.error(f"{ctx} Could not remove VM without DB row, remove it manually: {destroy_error}")
            return None
        finally:
            self._creating[info.id] -= 1

    async def _bring_up(self, info: GroupInfo, ovirt_id: str, name: str, resume: bool):
        """
        Start the VM, wait for its IP and run the Jenkins provisioning job.
        Every failure marks the instance 'failed', so the watchdog replaces it.
        """
        ctx = f"[{info.name}:{name}]"
        try:
            if not await self.ovirt.wait_until_created(ovirt_id, ctx):
                await self._mark_failed(ovirt_id, ctx, "VM did not become ready")
                return

            for attempt in range(self.start_retries):
                if await self.ovirt.start_vm(ovirt_id, ctx):
                    break
                if attempt < self.start_retries - 1:
                    logger.warning(
                        f"{ctx} Failed to start VM, attempt {attempt + 1}/{self.start_retries}, "
                        f"retrying in {self.start_delay}s..."
                    )
                    await asyncio.sleep(self.start_delay)
            else:
                await self._mark_failed(ovirt_id, ctx, f"VM did not start after {self.start_retries} attempts")
                return

            async with get_db() as db:
                await set_instance_status(db, ovirt_id, "up")

            logger.info(f"{ctx} Waiting for IP address...")
            result = await self.ovirt.wait_for_vm_ip(ovirt_id, ctx, timeout=config.OVIRT_VM_IP_TIMEOUT, interval=5)
            if not result:
                await self._mark_failed(ovirt_id, ctx, f"no IP within {config.OVIRT_VM_IP_TIMEOUT}s")
                return

            vm_name, vm_ip = result
            if ovirt_id in self._deleting:
                logger.info(f"{ctx} The instance is being deleted, the Jenkins job is not started")
                return
            logger.info(f"{ctx} VM ready at {vm_ip}, triggering Jenkins job with role={info.ansible_role}")
            self.jenkins_monitor.start_monitoring(ovirt_id, vm_name, vm_ip, info.ansible_role, resume=resume)
            if not resume:
                self.notifier.send_info(f"[{info.name}] New VM {vm_name} ready at {vm_ip}")

        except VmNotFound:
            logger.error(f"{ctx} VM disappeared from oVirt, removing it from DB")
            async with get_db() as db:
                await delete_instance(db, ovirt_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.exception(f"{ctx} Bring-up failed: {e}")
            await self._mark_failed(ovirt_id, ctx, str(e))

    async def _mark_failed(self, ovirt_id: str, ctx: str, reason: str):
        logger.error(f"{ctx} Marking instance as failed: {reason}")
        try:
            async with get_db() as db:
                await update_instance(db, ovirt_id, {"status": FAILED})
        except Exception as e:
            logger.error(f"{ctx} Could not mark instance as failed: {e}")

    async def recover_inflight_instances(self):
        """
        After a restart, continue bringing up instances that were still being provisioned
        (running Jenkins builds are awaited instead of being started again).
        """
        async with get_db() as db:
            instances = await get_unprovisioned_instances(db)
            groups = {str(g.id): g for g in await list_autoscaling_groups(db)}

        for inst in instances:
            ovirt_id = str(inst.instance_id)
            group = groups.get(str(inst.autoscaling_group_id))
            if group is None or group.marked_for_deletion or self.jenkins_monitor.is_monitoring(ovirt_id):
                continue
            name = await self._vm_name(inst, group.naming_template)
            logger.info(f"[{group.name}:{name}] Resuming provisioning after restart")
            self._spawn(self._bring_up(GroupInfo.of(group), ovirt_id, name, resume=True), name=f"resume:{name}")

    # ------------------------------------------------------------------
    # Scale in: drain -> wait until idle -> delete
    # ------------------------------------------------------------------

    async def _start_drain(self, db, group, state: GroupState, amount: int, metric_name: str,
                           share_limits: dict[str, float] | None = None) -> int:
        """
        Phase 1: pick idle instances (lowest load, then oldest), take their Jenkins agents
        offline and mark them 'terminating'. Returns the number of instances drained.
        """
        candidates = [i for i in state.provisioned if str(i.instance_id) not in self._deleting]
        if not candidates:
            logger.warning(f"[{group.name}] No provisioned instances available to drain")
            return 0

        names = await self._vm_names(candidates, group.naming_template)
        if group.kubernetes_node:
            idle = await self._removable_nodes(group, candidates, names)
        else:
            idle = await self._idle_workers(group, candidates, names)

        if not idle:
            logger.warning(
                f"[{group.name}] No idle instances available for draining. "
                f"All {len(candidates)} are busy or unreachable."
            )
            busy = "nodes are protected or cannot be checked" if group.kubernetes_node else "instances busy with active jobs"
            self.notifier.send_warning(
                f"[{group.name}] Scale down postponed: all {busy}",
                throttle_key=f"{group.id}:busy"
            )
            return 0

        usage = None
        if group.kubernetes_node and share_limits:
            usage = await self._node_usage(group, state.provisioned)
            if usage is None:
                return 0

        loads = await self.metrics.get_instance_loads(
            group.name, {str(i.instance_id): names[str(i.instance_id)] for i in idle},
            policy.load_metric(group.kubernetes_node, metric_name)
        )

        drained = []
        for inst in policy.drain_order(idle, loads):
            if len(drained) >= amount:
                break
            iid = str(inst.instance_id)
            hostname = names[iid]
            if usage is not None:
                overload = self._overload_after_removal(usage, set(drained) | {hostname}, share_limits)
                if overload:
                    logger.info(f"[{group.name}] Node {hostname} is kept: without it {overload}")
                    continue
            if not await self._take_out_of_service(group, hostname):
                logger.warning(f"[{group.name}] Could not {self._out_of_service_action(group)} {hostname}, not draining it")
                # some agents may already be offline: bring them back, the instance keeps serving
                await self._return_to_service(group, hostname)
                continue
            if iid in self._deleting or not await mark_instance_draining(db, iid):
                continue  # removed via API meanwhile (its agents stay offline)
            drained.append(hostname)
            logger.info(
                f"[{group.name}] Instance {hostname} marked as 'terminating' "
                f"(load={loads.get(iid, 0.0):.1f}%), it is deleted once idle"
            )

        if drained:
            self.notifier.reset(f"{group.id}:busy")
            self.notifier.send_info(
                f"[{group.name}] Started graceful drain of {', '.join(drained)}; "
                f"instances are removed once idle"
            )
        return len(drained)

    async def _idle_workers(self, group, candidates: list, names: dict[str, str]) -> list:
        job_data = await self.job_checker.check_multiple_instances(list(names.items()))
        idle = []
        for inst in candidates:
            iid = str(inst.instance_id)
            jobs, worker_type = job_data.get(iid, (None, None))
            if jobs == 0:
                idle.append(inst)
            elif jobs is None:
                logger.warning(f"[{group.name}] Instance {names[iid]} job check failed, treating as busy")
            else:
                logger.info(f"[{group.name}] Instance {names[iid]} ({worker_type}): {jobs} active job(s), keeping")
        return idle

    async def _removable_nodes(self, group, candidates: list, names: dict[str, str]) -> list:
        try:
            protected = await self.k8s.protected_nodes([names[str(i.instance_id)] for i in candidates])
        except Exception as e:
            logger.warning(f"[{group.name}] Cannot check the Kubernetes nodes before a scale-down: {e}")
            return []
        removable = []
        for inst in candidates:
            hostname = names[str(inst.instance_id)]
            if hostname in protected:
                logger.info(f"[{group.name}] Node {hostname} is kept: {protected[hostname]}")
            else:
                removable.append(inst)
        return removable

    async def _node_usage(self, group, instances: list) -> dict | None:
        names = await self._vm_names(instances, group.naming_template)
        try:
            return await self.k8s.node_usage(list(names.values()))
        except Exception as e:
            logger.warning(f"[{group.name}] Cannot read the requests of the Kubernetes nodes: {e}")
            return None

    @staticmethod
    def _overload_after_removal(usage: dict, removed: set[str], limits: dict[str, float]) -> str | None:
        for resource, limit in limits.items():
            share = share_after_removal(usage, removed, resource)
            if share > limit:
                return f"{resource} requests would be {share:.0f}% of the remaining nodes (limit {limit:.0f}%)"
        return None

    @staticmethod
    def _out_of_service_action(group) -> str:
        return "cordon node" if group.kubernetes_node else "disable Jenkins agents of"

    async def _take_out_of_service(self, group, hostname: str) -> bool:
        if group.kubernetes_node:
            return await self.k8s.set_unschedulable(hostname, True)
        return await self.job_checker.disable_jenkins_agents(hostname)

    async def _return_to_service(self, group, hostname: str) -> bool:
        if group.kubernetes_node:
            return await self.k8s.set_unschedulable(hostname, False)
        return await self.job_checker.enable_jenkins_agents(hostname)

    async def _drain_nodes(self, group, candidates: list, names: dict[str, str]) -> dict[str, int | None]:
        results = await asyncio.gather(
            *(self.k8s.drain_step(names[str(inst.instance_id)]) for inst in candidates), return_exceptions=True
        )
        remaining = {}
        for inst, result in zip(candidates, results):
            iid = str(inst.instance_id)
            if isinstance(result, Exception):
                logger.warning(f"[{group.name}] Drain of node {names[iid]} failed: {result}")
                remaining[iid] = None
            else:
                remaining[iid] = result
        return remaining

    async def _undrain(self, db, group, draining: list, needed: int) -> int:
        """
        Capacity is needed again: return draining instances to service instead of creating VMs.
        Removals requested via API are never cancelled.
        """
        restored = []
        for inst in draining:
            if len(restored) >= needed:
                break
            iid = str(inst.instance_id)
            if iid in self._deleting or inst.termination_requested:
                continue
            hostname = await self._vm_name(inst, group.naming_template)
            if not await self._return_to_service(group, hostname):
                logger.warning(f"[{group.name}] Could not return {hostname} to service, keeping it draining")
                continue
            if iid in self._deleting or not await cancel_instance_drain(db, iid):
                # deleted or removal requested via API meanwhile: take the agents offline again
                await self._take_out_of_service(group, hostname)
                continue
            self._drain_started.pop(iid, None)
            restored.append(hostname)
            logger.info(f"[{group.name}] Drain of {hostname} cancelled, instance is serving again")

        if restored:
            self.notifier.send_info(f"[{group.name}] Drain cancelled for {', '.join(restored)}: capacity is needed")
        return len(restored)

    async def _reap_drained(self, group, draining: list):
        """
        Phase 2 (every cycle): delete drained instances that have no running jobs.
        Immediate removals requested via API are deleted by _schedule_requested_terminations.
        """
        candidates = [
            i for i in draining
            if str(i.instance_id) not in self._deleting and i.termination_requested != IMMEDIATE
        ]
        if not candidates:
            return

        names = await self._vm_names(candidates, group.naming_template)
        if group.kubernetes_node:
            remaining = await self._drain_nodes(group, candidates, names)
            job_data = {iid: (count, "kubernetes") for iid, count in remaining.items()}
        else:
            for inst in candidates:
                if inst.termination_requested == DRAIN:
                    # The API takes the agents offline on a best effort basis; make sure they get no new builds
                    hostname = names[str(inst.instance_id)]
                    if not await self.job_checker.disable_jenkins_agents(hostname):
                        logger.warning(f"[{group.name}] Could not take Jenkins agents of {hostname} offline, retrying")

            job_data = await self.job_checker.check_multiple_instances(
                [(str(i.instance_id), names[str(i.instance_id)]) for i in candidates if i.provisioned]
            )

        for inst in candidates:
            iid = str(inst.instance_id)
            hostname = names[iid]
            if group.kubernetes_node:
                jobs = job_data.get(iid, (None, None))[0]
            else:
                # an instance that never finished provisioning runs no CI jobs
                jobs = job_data.get(iid, (None, None))[0] if inst.provisioned else 0

            if jobs is None:
                jobs = await self._jobs_when_check_failed(group, iid, hostname)
                if jobs is None:
                    continue
            else:
                self._unreachable_since.pop(iid, None)

            if jobs == 0:
                logger.info(f"[{group.name}] Drained instance {hostname} is idle, deleting")
                if inst.termination_requested:
                    self._spawn_delete(group.name, iid, hostname, reason="drained, requested via API",
                                       notify=f"[{group.name}] Removed instance {hostname} (requested via API)",
                                       kubernetes_node=group.kubernetes_node)
                else:
                    self._spawn_delete(group.name, iid, hostname, reason="drained",
                                       notify=f"[{group.name}] Terminated drained instance {hostname}",
                                       kubernetes_node=group.kubernetes_node)
            elif group.kubernetes_node:
                self._warn_slow_drain(group, iid, hostname, jobs)
            else:
                logger.info(f"[{group.name}] Drained instance {hostname} still has {jobs} active job(s)")

    def _warn_slow_drain(self, group, ovirt_id: str, hostname: str, pods: int):
        started = self._drain_started.setdefault(ovirt_id, time.monotonic())
        minutes = (time.monotonic() - started) / 60
        logger.info(f"[{group.name}] Drained node {hostname} still has {pods} pod(s) to evict")
        if minutes >= config.K8S_DRAIN_WARN_MINUTES:
            self.notifier.send_warning(
                f"[{group.name}] Node {hostname} has been draining for {minutes:.0f} min, "
                f"{pods} pod(s) are left (disruption budgets?)",
                throttle_key=f"{ovirt_id}:drain"
            )

    async def _jobs_when_check_failed(self, group, ovirt_id: str, hostname: str) -> int | None:
        """
        The jobs of a draining instance could not be checked. 0 if it surely has none
        (VM gone or down) or the check has been failing for DRAIN_UNREACHABLE_TIMEOUT_MINUTES,
        None to keep waiting.
        """
        try:
            vm = await self.ovirt.get_vm(ovirt_id)
        except Exception as e:
            logger.warning(f"[{group.name}] Drained instance {hostname}: job check and VM lookup failed: {e}")
            return None
        if vm is None or vm_status(vm) == "down":
            return 0
        if group.kubernetes_node:
            logger.warning(f"[{group.name}] Drained node {hostname}: the Kubernetes check failed, waiting")
            return None

        first_failure = self._unreachable_since.setdefault(ovirt_id, time.monotonic())
        waited = time.monotonic() - first_failure
        if waited < config.DRAIN_UNREACHABLE_TIMEOUT_MINUTES * 60:
            logger.warning(
                f"[{group.name}] Drained instance {hostname}: job check failed "
                f"(VM {vm_status(vm) or 'unknown'}), waiting"
            )
            return None
        logger.warning(
            f"[{group.name}] Drained instance {hostname}: jobs unknown for {waited / 60:.0f} min, deleting"
        )
        return 0

    def _claim(self, ovirt_id: str) -> bool:
        """Reserve an instance for deletion; False if it is already being deleted"""
        if ovirt_id in self._deleting:
            return False
        self._deleting.add(ovirt_id)
        return True

    def _spawn_delete(self, group_name: str, ovirt_id: str, hostname: str, reason: str,
                      notify: str | None = None, warn: bool = False, disable_agents: bool = False,
                      kubernetes_node: bool = False) -> bool:
        if not self._claim(ovirt_id):
            return False
        self._spawn(
            self._delete_claimed(group_name, ovirt_id, hostname, reason, notify, warn, disable_agents, kubernetes_node),
            name=f"delete:{hostname}"
        )
        return True

    async def _delete_claimed(self, group_name: str, ovirt_id: str, hostname: str, reason: str,
                              notify: str | None = None, warn: bool = False, disable_agents: bool = False,
                              kubernetes_node: bool = False) -> bool:
        """Delete a claimed instance: VM in oVirt, then its DB row. Releases the claim."""
        ctx = f"[{group_name}:{hostname}]"
        try:
            self.jenkins_monitor.cancel(ovirt_id)
            if disable_agents:
                await self.job_checker.disable_jenkins_agents(hostname)
            if not await self.ovirt.destroy_vm(ovirt_id, ctx):
                logger.error(f"{ctx} VM deletion failed, will retry later")
                return False
            async with get_db() as db:
                await delete_instance(db, ovirt_id)
            self.job_checker.forget(ovirt_id)
            self._unreachable_since.pop(ovirt_id, None)
            self._drain_started.pop(ovirt_id, None)
            if kubernetes_node:
                await self._remove_node(ctx, hostname)
            self.actions[(group_name, "instance_deleted")] += 1
            logger.info(f"{ctx} Removed ({reason})")
            if notify:
                (self.notifier.send_warning if warn else self.notifier.send_info)(notify)
            return True
        finally:
            self._deleting.discard(ovirt_id)

    async def _remove_node(self, ctx: str, hostname: str):
        deadline = time.monotonic() + config.K8S_NODE_DELETE_TIMEOUT
        while True:
            try:
                node = await self.k8s.get_node(hostname)
            except Exception as e:
                logger.warning(f"{ctx} Could not read the Node object, it is left in place: {e}")
                return
            if node is None:
                return
            if not is_ready(node):
                if await self.k8s.delete_node(hostname):
                    logger.info(f"{ctx} Node object removed from Kubernetes")
                return
            if time.monotonic() >= deadline:
                logger.warning(
                    f"{ctx} Node is still Ready {config.K8S_NODE_DELETE_TIMEOUT}s after its VM was deleted, "
                    f"left in place"
                )
                return
            await asyncio.sleep(config.K8S_NODE_DELETE_INTERVAL)

    # Removal requested via API (DELETE /instances/{id}). The request is stored with the
    # instance (termination_requested) by any API instance; only the active controller deletes
    # VMs: 'drain' ones in _reap_drained once idle, 'immediate' ones right away.

    async def on_termination_requested(self, inst, group):
        """
        Called by the API once the request is stored: the active controller starts an immediate
        deletion right away; otherwise the Jenkins agents are taken offline now, so the VM gets
        no new builds (best effort: the active controller does it as well).
        """
        if inst.termination_requested == IMMEDIATE and self.terminate_instance(str(inst.instance_id)):
            return  # the deletion takes the agents offline first
        if group is None:
            return
        hostname = await self._vm_name(inst, group.naming_template)
        if not await self._take_out_of_service(group, hostname):
            logger.warning(f"[api] Could not take {hostname} out of service, the controller retries")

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
                                   disable_agents=True, kubernetes_node=bool(group and group.kubernetes_node))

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
                self._delete_claimed(group.name, iid, names[iid], reason="group deleted", disable_agents=True,
                                     kubernetes_node=bool(group.kubernetes_node))
                for iid in names if self._claim(iid)
            ]
            await asyncio.gather(*deletions, return_exceptions=True)

        if self._creating.get(group_id):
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
            if self.jenkins_monitor.is_monitoring(iid):
                continue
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
                kubernetes_node=bool(group and group.kubernetes_node)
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
            display = f"{new_instance_name(group.naming_template, inst.id)} ({group.name})" if group else iid
            logger.warning(f"[cleanup] Instance {display} not found in oVirt, removing from DB")
            try:
                async with get_db() as db:
                    await delete_instance(db, iid)
                self.ovirt.forget(iid)
                orphaned += 1
            except Exception as e:
                logger.error(f"[cleanup] Failed to remove orphaned instance {display}: {e}")

        if orphaned:
            logger.info(f"[cleanup] Cleaned up {orphaned} orphaned instances")
        else:
            logger.debug("[cleanup] No orphaned instances found")

    # ------------------------------------------------------------------
    # Health and metrics
    # ------------------------------------------------------------------

    def _record_stats(self, group, state: GroupState):
        self.group_stats[str(group.id)] = {
            "name": group.name,
            "desired": group.desired_capacity,
            "serving": state.serving_count,
            "provisioned": len(state.provisioned),
            "pending": state.pending_count,
            "draining": len(state.draining),
            "failed": len(state.failed),
            "updated_at": time.time(),
        }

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
            "provisioning_jobs": len(self.jenkins_monitor.active_jobs),
        }

    def render_metrics(self) -> str:
        """Prometheus text exposition format"""
        def esc(value: str) -> str:
            return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

        lines = [
            "# HELP ovirt_autoscaler_up Controller main loop is alive and recent",
            "# TYPE ovirt_autoscaler_up gauge",
            f"ovirt_autoscaler_up {1 if self.health()['healthy'] else 0}",
            "# HELP ovirt_autoscaler_leader This instance holds the controller lock",
            "# TYPE ovirt_autoscaler_leader gauge",
            f"ovirt_autoscaler_leader {1 if self.is_leader else 0}",
            "# HELP ovirt_autoscaler_last_loop_timestamp_seconds Last completed main loop iteration",
            "# TYPE ovirt_autoscaler_last_loop_timestamp_seconds gauge",
            f"ovirt_autoscaler_last_loop_timestamp_seconds {self.last_loop_at or 0}",
            "# HELP ovirt_autoscaler_background_tasks Running background tasks",
            "# TYPE ovirt_autoscaler_background_tasks gauge",
            f"ovirt_autoscaler_background_tasks {len(self._tasks)}",
            "# HELP ovirt_autoscaler_group_desired_capacity Desired capacity of the group",
            "# TYPE ovirt_autoscaler_group_desired_capacity gauge",
        ]
        for stats in self.group_stats.values():
            lines.append(f'ovirt_autoscaler_group_desired_capacity{{group="{esc(stats["name"])}"}} {stats["desired"]}')

        lines += [
            "# HELP ovirt_autoscaler_group_instances Instances of the group by state",
            "# TYPE ovirt_autoscaler_group_instances gauge",
        ]
        for stats in self.group_stats.values():
            for state in ("serving", "provisioned", "pending", "draining", "failed"):
                lines.append(
                    f'ovirt_autoscaler_group_instances{{group="{esc(stats["name"])}",state="{state}"}} {stats[state]}'
                )

        lines += [
            "# HELP ovirt_autoscaler_actions_total Scaling actions since start",
            "# TYPE ovirt_autoscaler_actions_total counter",
        ]
        for (group_name, action), count in sorted(self.actions.items()):
            lines.append(f'ovirt_autoscaler_actions_total{{group="{esc(group_name)}",action="{action}"}} {count}')

        return "\n".join(lines) + "\n"
