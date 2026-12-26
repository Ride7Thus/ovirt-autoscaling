from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from ovirt_autoscaling.controller import policy
from ovirt_autoscaling.controller.policy import RuleEval

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def rule(metric="cpu", op=">", threshold=70, ep=3, adj=1):
    return SimpleNamespace(metric_name=metric, comparison_operator=op, threshold=threshold,
                           evaluation_period=ep, adjustment_value=adj)


def classify(*evals, soft=True):
    return policy.classify(list(evals), soft_scale_down_enabled=soft, soft_divisor=10)


@pytest.mark.parametrize("op,value,expected", [
    (">", 71, True), (">", 70, False), (">=", 70, True),
    ("<", 19, True), ("<", 20, False), ("<=", 20, True),
    ("!=", 1, False),
])
def test_is_triggered(op, value, expected):
    assert policy.is_triggered(op, value, 70 if op.startswith(">") else 20) is expected


def test_missing_data_is_not_idle():
    """Prometheus outage: value=None must never lead to a scale-down"""
    signals = classify(RuleEval(rule("cpu"), None))
    assert signals.no_data and not signals.soft_down
    assert policy.scale_down_decision(signals) is None


def test_scale_up_wins_over_soft_scale_down_whatever_the_rule_order():
    cpu_idle = RuleEval(rule("cpu"), 5.0)
    ram_high = RuleEval(rule("ram", threshold=80), 95.0)
    for evals in ((cpu_idle, ram_high), (ram_high, cpu_idle)):
        signals = classify(*evals)
        assert [ev.rule.metric_name for ev in signals.up] == ["ram"]
        assert policy.scale_down_decision(signals) is None


def test_one_rule_without_data_blocks_scale_down_of_the_others():
    signals = classify(RuleEval(rule("cpu"), 2.0), RuleEval(rule("ram"), None))
    assert policy.scale_down_decision(signals) is None


def test_soft_scale_down_only_below_threshold_divided_by_divisor():
    assert policy.scale_down_decision(classify(RuleEval(rule(threshold=70), 7.5))) is None
    decision = policy.scale_down_decision(classify(RuleEval(rule(threshold=70, ep=5), 6.9)))
    assert decision.kind == "soft" and decision.amount == 1 and decision.evaluation_period == 5


def test_soft_scale_down_disabled():
    assert policy.scale_down_decision(classify(RuleEval(rule(), 1.0), soft=False)) is None


def test_hard_scale_down_uses_strongest_rule():
    signals = classify(
        RuleEval(rule("cpu", "<", 20, adj=1), 10.0),
        RuleEval(rule("ram", "<=", 30, adj=3, ep=10), 25.0),
        RuleEval(rule("cpu", ">", 70), 3.0),  # also soft, hard wins
    )
    decision = policy.scale_down_decision(signals)
    assert decision.kind == "hard"
    assert decision.amount == 3
    assert decision.metric_name == "ram"
    assert decision.evaluation_period == 10


def test_greater_or_equal_rules_scale_up():
    signals = classify(RuleEval(rule(op=">="), 70.0))
    assert len(signals.up) == 1


def scale_up_ctx(**overrides):
    values = dict(capacity_limit=10, current_count=4, provisioned_count=4, recent_scale_ups=0,
                  rate_limit_count=2, rate_limit_window=12, critical_multiplier=1.5)
    values.update(overrides)
    return policy.ScaleUpContext(**values)


def test_should_scale_up_without_pending():
    ok, _ = policy.should_scale_up(scale_up_ctx(), 90, 70, mature_count=4, fresh_count=0)
    assert ok


def test_should_scale_up_respects_capacity_limit_and_rate_limit():
    ok, reason = policy.should_scale_up(scale_up_ctx(capacity_limit=4), 90, 70, 4, 0)
    assert not ok and "capacity limit" in reason
    ok, reason = policy.should_scale_up(scale_up_ctx(recent_scale_ups=2), 90, 70, 4, 0)
    assert not ok and "rate limit" in reason


def test_should_scale_up_predicts_effect_of_pending_instances():
    # 2 mature at 90%, 2 pending: expected 45% < 70% -> wait
    ctx = scale_up_ctx(current_count=4, provisioned_count=2)
    ok, reason = policy.should_scale_up(ctx, 90, 70, mature_count=2, fresh_count=0)
    assert not ok and "should resolve" in reason
    # critical load overrides the prediction
    ok, reason = policy.should_scale_up(ctx, 110, 70, mature_count=2, fresh_count=0)
    assert ok and "critical" in reason
    # 3 mature at 99%, 1 pending: expected 74% > 70% -> scale
    ctx = scale_up_ctx(current_count=4, provisioned_count=3)
    ok, _ = policy.should_scale_up(ctx, 99, 70, mature_count=3, fresh_count=0)
    assert ok


def test_profile_limit_is_int_when_ram_binds():
    limit = policy.profile_instance_limit(cpu_max=100, ram_max=24, vm_cpu=2, vm_ram_gb=4.0)
    assert limit == 6 and isinstance(limit, int)
    assert isinstance(policy.clamp_desired(10, 1, 20, limit), int)


def test_clamp_desired():
    assert policy.clamp_desired(0, 1, 5) == 1
    assert policy.clamp_desired(9, 1, 5) == 5
    assert policy.clamp_desired(4, 1, 5, profile_limit=3) == 3


def test_scale_down_cooldown():
    cooldown = timedelta(minutes=9)
    assert policy.scale_down_not_before(None, None, cooldown) == policy.EPOCH
    provisioned = NOW - timedelta(minutes=5)
    assert policy.scale_down_not_before(None, provisioned, cooldown) == provisioned + cooldown
    timer = NOW + timedelta(minutes=30)
    assert policy.scale_down_not_before(timer, provisioned, cooldown) == timer
    # naive timestamps are UTC
    assert policy.scale_down_not_before(timer.replace(tzinfo=None), None, cooldown) == timer


def test_is_mature():
    assert policy.is_mature(None, NOW, 5, 1)
    assert not policy.is_mature(NOW - timedelta(minutes=5), NOW, 5, 1)
    assert policy.is_mature(NOW - timedelta(minutes=6), NOW, 5, 1)
    assert policy.is_mature((NOW - timedelta(minutes=6)).replace(tzinfo=None), NOW, 5, 1)


def test_plan_scale_out():
    # genuine gap: desired raised from 2 to 5, nothing failed
    assert policy.plan_scale_out(3, 0, 1, 2, 5) == policy.ScaleOutPlan(create=3)
    # 1 of 3 missing instances failed: create only the genuine part
    assert policy.plan_scale_out(3, 1, 1, 2, 5) == policy.ScaleOutPlan(create=2)
    # gap caused by failures: lower desired, then evaluate the rules
    assert policy.plan_scale_out(2, 2, 1, 3, 5) == policy.ScaleOutPlan(new_desired=3, evaluate_rules=True)
    # at min_size: create a replacement
    assert policy.plan_scale_out(1, 1, 1, 0, 1) == policy.ScaleOutPlan(create=1)


def test_drain_order_lowest_load_then_oldest():
    a = SimpleNamespace(instance_id="a", provisioned_at=NOW - timedelta(hours=1))
    b = SimpleNamespace(instance_id="b", provisioned_at=NOW - timedelta(hours=5))
    c = SimpleNamespace(instance_id="c", provisioned_at=None)
    d = SimpleNamespace(instance_id="d", provisioned_at=(NOW - timedelta(hours=2)).replace(tzinfo=None))
    ordered = policy.drain_order([a, b, c, d], {"a": 1.0, "b": 1.0, "c": 50.0, "d": 1.0})
    assert [i.instance_id for i in ordered] == ["b", "d", "a", "c"]


def replacement(unhealthy, *, desired=4, in_service=4, pending=0, total=4, replacing=0, terminating=0,
                policy_pct=None, room=None):
    min_pct, max_pct = policy_pct or (None, None)
    return policy.plan_replacement(list(unhealthy), desired=desired, in_service=in_service, pending=pending,
                                   total=total, replacing=replacing, terminating_unhealthy=terminating,
                                   min_pct=min_pct, max_pct=max_pct, room=room)


def test_plan_replacement_without_a_policy_terminates_all_first():
    assert replacement("ab") == policy.ReplacementPlan(terminate=["a", "b"])
    assert replacement("") == policy.ReplacementPlan()


def test_plan_replacement_launches_first_up_to_the_maximum():
    # 200 % of 4: up to 8 instances
    assert replacement("abc", policy_pct=(100, 200)) == policy.ReplacementPlan(launch=["a", "b", "c"])
    # 110 % of 4 rounds down to 4: still one above desired
    assert replacement("ab", policy_pct=(100, 110)) == policy.ReplacementPlan(launch=["a"])
    # replacements in flight count
    assert replacement("ab", policy_pct=(100, 110), total=5, replacing=1) == policy.ReplacementPlan()
    # the cluster profile bounds them
    assert replacement("abc", policy_pct=(90, 200), room=2) == policy.ReplacementPlan(launch=["a", "b"])


def test_plan_replacement_without_room_terminates_first():
    assert replacement("ab", policy_pct=(100, 200), room=0) == policy.ReplacementPlan(terminate=["a"], no_room=True)
    # a replacement in flight frees the room: wait for it
    assert replacement("ab", policy_pct=(100, 200), room=0, replacing=1, total=5) == policy.ReplacementPlan()


def test_plan_replacement_terminate_first_keeps_the_minimum_in_service():
    assert replacement("abcd", policy_pct=(50, 100)) == policy.ReplacementPlan(terminate=["a", "b"])
    # 90 % of 4 is 4 (rounded up): one at a time, when nothing else is being replaced
    assert replacement("ab", policy_pct=(90, 100)) == policy.ReplacementPlan(terminate=["a"])
    assert replacement("ab", policy_pct=(90, 100), terminating=1, in_service=3) == policy.ReplacementPlan()
    assert replacement("ab", policy_pct=(90, 100), pending=1) == policy.ReplacementPlan()
