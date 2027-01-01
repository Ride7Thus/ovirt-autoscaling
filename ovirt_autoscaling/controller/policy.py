"""
Scaling decisions as pure functions (no DB, oVirt or network access),
so the decision logic can be covered by unit tests.
"""
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from ovirt_autoscaling import lifecycle

# '>' rules scale up when the metric is above the threshold (and drive the
# soft scale-down when it is far below it); '<' rules scale down.
UP_OPERATORS = (">", ">=")
DOWN_OPERATORS = ("<", "<=")

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# Sorts instances that are not in service yet after those that are
FAR_FUTURE = datetime(9999, 1, 1, tzinfo=timezone.utc)

MANUAL = "manual"
METRICS = "metrics"


def rules_apply(scaling_mode: str | None) -> bool:
    """Scaling rules change desired_capacity in the 'metrics' mode only"""
    return (scaling_mode or METRICS) == METRICS


def vm_size(specs: dict, vm_cpu: int | None, vm_ram: int | None) -> tuple[int, float]:
    return (vm_cpu or specs["cpu"], vm_ram or specs["ram_gb"])


def ensure_aware(dt: datetime | None) -> datetime | None:
    """Timestamps without tzinfo are UTC"""
    if dt is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


def is_triggered(operator: str, value: float, threshold: float) -> bool:
    if operator == ">":
        return value > threshold
    if operator == ">=":
        return value >= threshold
    if operator == "<":
        return value < threshold
    if operator == "<=":
        return value <= threshold
    return False


def is_mature(provisioned_at: datetime | None, now: datetime, evaluation_period: int, buffer_minutes: int) -> bool:
    """
    An instance takes part in metrics only after it has been provisioned for the whole
    evaluation period (+ buffer). Rows provisioned before provisioned_at existed are old.
    """
    if provisioned_at is None:
        return True
    return now - ensure_aware(provisioned_at) >= timedelta(minutes=evaluation_period + buffer_minutes)


@dataclass(frozen=True)
class RuleEval:
    """Result of evaluating one scaling rule. value=None means "no data", never 0% load."""
    rule: object
    value: float | None

    @property
    def threshold(self) -> float:
        return float(self.rule.threshold)

    @property
    def triggered(self) -> bool:
        return self.value is not None and is_triggered(self.rule.comparison_operator, self.value, self.threshold)


@dataclass
class Signals:
    up: list[RuleEval] = field(default_factory=list)
    hard_down: list[RuleEval] = field(default_factory=list)
    soft_down: list[RuleEval] = field(default_factory=list)
    no_data: list[RuleEval] = field(default_factory=list)


def classify(evals: list[RuleEval], soft_scale_down_enabled: bool, soft_divisor: float) -> Signals:
    signals = Signals()
    for ev in evals:
        operator = ev.rule.comparison_operator
        if operator not in UP_OPERATORS and operator not in DOWN_OPERATORS:
            continue
        if ev.value is None:
            signals.no_data.append(ev)
        elif operator in UP_OPERATORS:
            if ev.triggered:
                signals.up.append(ev)
            elif soft_scale_down_enabled and ev.value < ev.threshold / soft_divisor:
                signals.soft_down.append(ev)
        elif ev.triggered:
            signals.hard_down.append(ev)
    return signals


@dataclass(frozen=True)
class DownDecision:
    amount: int
    evals: tuple
    kind: str  # 'hard' | 'soft'

    @property
    def evaluation_period(self) -> int:
        return max(ev.rule.evaluation_period for ev in self.evals)

    @property
    def metric_name(self) -> str:
        return self.evals[0].rule.metric_name


def scale_down_decision(signals: Signals) -> DownDecision | None:
    """
    Scale down only when no rule asks for more capacity and every rule has data:
    a rule we could not evaluate (Prometheus down, no mature VMs, ...) blocks scale-down.
    Hard ('<') rules win over the soft scale-down of '>' rules.
    """
    if signals.up or signals.no_data:
        return None
    if signals.hard_down:
        strongest = max(signals.hard_down, key=lambda ev: ev.rule.adjustment_value)
        others = tuple(ev for ev in signals.hard_down if ev is not strongest)
        return DownDecision(strongest.rule.adjustment_value, (strongest,) + others, "hard")
    if signals.soft_down:
        return DownDecision(1, tuple(signals.soft_down), "soft")
    return None


@dataclass(frozen=True)
class ScaleUpContext:
    capacity_limit: int       # min(max_size, instances the cluster profile can hold)
    current_count: int        # serving instances, including ones still provisioning
    provisioned_count: int
    recent_scale_ups: int     # instances created within the rate-limit window
    rate_limit_count: int
    rate_limit_window: int
    critical_multiplier: float


def should_scale_up(ctx: ScaleUpContext, metric_value: float, threshold: float,
                    mature_count: int, fresh_count: int) -> tuple[bool, str]:
    """Hybrid decision for one triggered '>' rule: limits, rate limit, then predictive check"""
    threshold = float(threshold)
    pending_count = ctx.current_count - ctx.provisioned_count

    if ctx.current_count >= ctx.capacity_limit:
        return False, f"at capacity limit={ctx.capacity_limit}"

    if ctx.recent_scale_ups >= ctx.rate_limit_count:
        return False, (
            f"rate limit: {ctx.recent_scale_ups} instances created in last "
            f"{ctx.rate_limit_window}min (max: {ctx.rate_limit_count})"
        )

    if pending_count > 0:
        total_expected = mature_count + fresh_count + pending_count
        # Predict the metric once pending and fresh instances share the load
        expected = metric_value * mature_count / total_expected if mature_count > 0 else 0.0

        critical_threshold = threshold * ctx.critical_multiplier
        if metric_value >= critical_threshold:
            return True, (
                f"critical load {metric_value:.1f}% >= {critical_threshold:.1f}% "
                f"(pending instances will be insufficient)"
            )
        if expected < threshold:
            return False, (
                f"{pending_count} pending + {fresh_count} fresh instance(s) should resolve issue "
                f"(expected={expected:.1f}% < threshold={threshold})"
            )
        return True, (
            f"pending instances insufficient "
            f"(expected={expected:.1f}% still > threshold={threshold})"
        )

    return True, "load exceeds threshold, no pending instances"


def profile_instance_limit(cpu_max: int, ram_max: int, vm_cpu: int, vm_ram_gb: float) -> int:
    """How many VMs of the template fit into the cluster profile"""
    if vm_cpu <= 0 or vm_ram_gb <= 0:
        return 0
    return int(min(cpu_max // vm_cpu, ram_max // vm_ram_gb))


def clamp_desired(desired: int, min_size: int, max_size: int, profile_limit: int | None = None) -> int:
    value = min(max(min_size, desired), max_size)
    if profile_limit is not None:
        value = min(value, profile_limit)
    return value


def scale_down_not_before(timer_not_before_down: datetime | None,
                          latest_provisioned_at: datetime | None,
                          cooldown: timedelta) -> datetime:
    """Scale-down cooldown: max(last scale action timer, last provision + cooldown)"""
    candidates = [EPOCH]
    if timer_not_before_down is not None:
        candidates.append(ensure_aware(timer_not_before_down))
    if latest_provisioned_at is not None:
        candidates.append(ensure_aware(latest_provisioned_at) + cooldown)
    return max(candidates)


@dataclass(frozen=True)
class ScaleOutPlan:
    create: int = 0
    new_desired: int | None = None
    evaluate_rules: bool = False


def plan_scale_out(gap: int, failed_count: int, min_size: int, serving_count: int, desired: int,
                   keep_desired: bool = False) -> ScaleOutPlan:
    """
    Fewer serving instances than desired.
    If the gap is entirely caused by failed instances, lower desired (down to min_size)
    instead of retrying forever; at min_size create a replacement. Otherwise create
    the genuine part of the gap.
    keep_desired (manual scaling mode): desired_capacity is the operator's, never lowered,
    so replacements of failed instances are created, as AWS does.
    """
    if keep_desired:
        return ScaleOutPlan(create=gap)
    if gap <= failed_count:
        new_desired = max(min_size, serving_count)
        if new_desired == desired:
            return ScaleOutPlan(create=gap)
        return ScaleOutPlan(new_desired=new_desired, evaluate_rules=True)
    return ScaleOutPlan(create=gap - failed_count)


@dataclass(frozen=True)
class ReplacementPlan:
    """What to do with unhealthy instances this cycle"""
    launch: list = field(default_factory=list)     # launch a replacement first for these
    terminate: list = field(default_factory=list)  # terminate these first
    no_room: bool = False                          # launching first was wanted, the cluster profile is full


def plan_replacement(unhealthy: list, *, desired: int, in_service: int, pending: int, total: int,
                     replacing: int, terminating_unhealthy: int, min_pct: int | None, max_pct: int | None,
                     room: int | None) -> ReplacementPlan:
    """
    Like the AWS instance maintenance policy.

    unhealthy: unhealthy instances in service without a replacement yet, in the order to replace them
    in_service: instances in service (InService), the unhealthy ones included
    pending: instances being launched to serve (not replacements)
    total: instances that serve or are launched as replacements: serving + replacements
    replacing: replacements being launched
    terminating_unhealthy: unhealthy instances whose termination has started
    room: how many more VMs the cluster profile allows (None: no limit)

    Above 100 % maximum, replacements are launched first: as many as keep the instances at most
    max % of desired_capacity (at least one above it). Otherwise, and when the cluster profile
    has no room for a replacement, instances are terminated first: without a policy all of
    them, with one only as many as keep min % of desired_capacity in service, but always one
    when nothing else is being replaced or launched.
    """
    if not unhealthy:
        return ReplacementPlan()
    policy = min_pct is not None and max_pct is not None
    no_room = False
    if policy and max_pct > 100:
        if room is None or room > 0:
            limit = max(desired + 1, desired * max_pct // 100)
            count = min(len(unhealthy), limit - total)
            if room is not None:
                count = min(count, room)
            return ReplacementPlan(launch=list(unhealthy[:max(count, 0)]))
        if replacing:
            # a replacement in flight frees the room once the instance it replaces is gone
            return ReplacementPlan()
        no_room = True
    if not policy:
        return ReplacementPlan(terminate=list(unhealthy), no_room=no_room)
    allowed = max(in_service - math.ceil(desired * min_pct / 100), 0)
    if allowed == 0 and pending == 0 and replacing == 0 and terminating_unhealthy == 0:
        allowed = 1
    return ReplacementPlan(terminate=list(unhealthy[:allowed]), no_room=no_room)


def refresh_percentage(total: int, remaining: int) -> int:
    """Percentage of the instances of an instance refresh that were replaced"""
    if total <= 0:
        return 100
    return (total - remaining) * 100 // total


def next_checkpoint(checkpoints: list[int] | None, last: int, percentage: int) -> int | None:
    """
    The checkpoint an instance refresh has reached and not waited at yet: the highest one above
    `last` and at most `percentage`. 100 is the end of the refresh, not a pause.
    """
    reached = [c for c in checkpoints or () if last < c <= percentage and c < 100]
    return max(reached) if reached else None


def refresh_candidates(instances: list, ids: list[str], protected_mode: str, unhealthy: bool = False) -> list:
    """
    The instances of an instance refresh to replace now, oldest first: still serving, healthy
    (an unhealthy one is replaced by its health check), not protected from scale in unless the
    refresh replaces those too. `unhealthy`: nothing else replaces those (ReplaceUnhealthy is
    suspended), so they are replaced too, before the healthy ones.
    """
    wanted = set(ids)
    chosen = [i for i in instances if str(i.instance_id) in wanted and (unhealthy or i.health_status != "Unhealthy")
              and (protected_mode == "Refresh" or not i.protected_from_scale_in)]
    return sorted(chosen, key=lambda i: (i.health_status != "Unhealthy",
                                         ensure_aware(i.provisioned_at) or FAR_FUTURE, str(i.instance_id)))


def expired_instances(instances: list, lifetime: int | None, now: datetime) -> list:
    """Instances in service longer than the maximum instance lifetime of the group, oldest first"""
    if not lifetime:
        return []
    limit = timedelta(seconds=lifetime)
    old = [i for i in instances if i.provisioned_at is not None and ensure_aware(i.provisioned_at) + limit <= now]
    return sorted(old, key=lambda i: ensure_aware(i.provisioned_at))


def is_current(inst, launch) -> bool:
    """The instance has the launch template version the group launches (`launch`, a LaunchSpec or None: unknown)"""
    return launch is None or (str(inst.launch_template_id), inst.launch_template_version) == \
        (str(launch.launch_template_id), launch.version_number)


def launching_order(launching: list, launch=None) -> list:
    """
    Instances not in service yet, the ones to give up first: no host is suitable for, of another
    launch template version than the group launches, then those without an open launching hook,
    then the newest
    """
    return sorted(
        sorted(launching, key=lambda inst: ensure_aware(inst.created_at), reverse=True),
        key=lambda inst: (not getattr(inst, "placement_reason", None), is_current(inst, launch),
                          inst.lifecycle_state == lifecycle.PENDING_WAIT)
    )


def drain_order(idle_instances: list, loads: dict[str, float], launch=None) -> list:
    """
    Candidates for removal: instances of another launch template version than the group
    launches (`launch`, a LaunchSpec) first, then the lowest load, then the oldest
    """
    return sorted(
        idle_instances,
        key=lambda inst: (
            is_current(inst, launch),
            loads.get(str(inst.instance_id), 0.0),
            ensure_aware(inst.provisioned_at) or EPOCH,
        )
    )
