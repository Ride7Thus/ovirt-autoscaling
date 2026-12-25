import asyncio
import logging
import math
from datetime import datetime, timezone

import aiohttp

from ovirt_autoscaling import config
from ovirt_autoscaling.k8s import KubernetesClient
from ovirt_autoscaling.controller.policy import RuleEval, is_mature, is_request_metric

logger = logging.getLogger(__name__)

# Window used to rank instances by their current load when picking scale-down candidates
INSTANCE_LOAD_WINDOW_MINUTES = 3

_REGEX_META = set('\\.^$|?*+()[]{}')


def _regex_escape(name: str) -> str:
    return ''.join('\\' + ch if ch in _REGEX_META else ch for ch in name)


def _promql_string(value: str) -> str:
    return value.replace('\\', '\\\\').replace('"', '\\"')


def domain_matcher(vm_names: list[str]) -> str:
    """`domain=~"(a|b)"` matcher for a list of VM (libvirt domain) names"""
    alternation = '|'.join(_regex_escape(name) for name in vm_names)
    return f'domain=~"{_promql_string(f"({alternation})")}"'


def build_query(metric_name: str, vm_names: list[str], minutes: int, by_domain: bool = False) -> str:
    """PromQL for a metric averaged over all VMs, or per VM (by_domain=True)"""
    selector = domain_matcher(vm_names)
    aggregation = "avg by (domain)" if by_domain else "avg"
    metric = metric_name.lower()

    if metric == "cpu":
        # CPU: rate over evaluation period, then average across VMs
        return f"{aggregation}(rate(libvirt_domain_vcpu_time_seconds_total{{{selector}}}[{minutes}m])) * 100"

    if metric == "ram":
        # RAM: used share averaged over time for each VM, then averaged across VMs
        used_ratio = (
            f"(libvirt_domain_info_maximum_memory_bytes{{{selector}}} - "
            f"libvirt_domain_memory_stats_usable_bytes{{{selector}}})"
            f" / libvirt_domain_info_maximum_memory_bytes{{{selector}}}"
        )
        return f"{aggregation}(avg_over_time(({used_ratio})[{minutes}m:15s])) * 100"

    raise ValueError(f"Invalid metric type: {metric_name}")


def _sample_value(item: dict) -> float | None:
    value = item.get("value")
    if not value or len(value) < 2:
        return None
    try:
        number = float(value[1])
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


class PrometheusClient:
    """Minimal async client for the instant query API"""

    def __init__(self, url: str | None = None, timeout: int | None = None, attempts: int = 3):
        self.url = (url or config.PROMETHEUS_URL).rstrip("/")
        self.timeout = timeout or config.PROMETHEUS_TIMEOUT
        self.attempts = attempts
        self._session: aiohttp.ClientSession | None = None

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                # TLS verification stays disabled, as with the previous client (disable_ssl=True)
                connector=aiohttp.TCPConnector(ssl=False),
                timeout=aiohttp.ClientTimeout(total=self.timeout),
            )
        return self._session

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()

    async def query(self, promql: str) -> list[dict]:
        last_error: Exception | None = None
        for attempt in range(self.attempts):
            if attempt:
                await asyncio.sleep(attempt)
            try:
                async with self._get_session().get(f"{self.url}/api/v1/query", params={"query": promql}) as resp:
                    if resp.status >= 500:
                        last_error = RuntimeError(f"Prometheus returned HTTP {resp.status}")
                        continue
                    payload = await resp.json(content_type=None)
                    if resp.status != 200 or payload.get("status") != "success":
                        raise ValueError(f"Prometheus query failed (HTTP {resp.status}): {payload.get('error')}")
                    return payload["data"]["result"]
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                last_error = e
        raise last_error or RuntimeError("Prometheus query failed")

    async def average(self, promql: str) -> float:
        """Average of all returned samples; raises when there is no usable data"""
        values = [v for v in map(_sample_value, await self.query(promql)) if v is not None]
        if not values:
            raise ValueError("No data in Prometheus response")
        return sum(values) / len(values)

    async def by_label(self, promql: str, label: str) -> dict[str, float]:
        result = {}
        for item in await self.query(promql):
            key = (item.get("metric") or {}).get(label)
            value = _sample_value(item)
            if key is not None and value is not None:
                result[key] = value
        return result


class MetricsAnalyzer:
    def __init__(self, prometheus: PrometheusClient | None = None, kubernetes: KubernetesClient | None = None):
        self.prometheus = prometheus or PrometheusClient()
        self.kubernetes = kubernetes or KubernetesClient()
        # Extra time for Prometheus to accumulate data for a fresh instance
        self.maturity_buffer_minutes = config.METRICS_MATURITY_BUFFER_MINUTES

    async def close(self):
        await self.prometheus.close()
        await self.kubernetes.close()

    async def analyze(self, group_name: str, rules, instances, vm_names: dict[str, str],
                      now: datetime | None = None) -> list[RuleEval]:
        """
        Evaluate scaling rules over provisioned instances that are mature for each rule.

        vm_names maps oVirt VM id -> VM (libvirt domain) name. A rule that could not be
        evaluated gets value=None: missing data must not look like an idle group.
        """
        now = now or datetime.now(timezone.utc)
        results = []

        for rule in rules:
            if is_request_metric(rule.metric_name):
                results.append(await self._analyze_requests(group_name, rule, instances, vm_names))
                continue
            ep_min = rule.evaluation_period
            mature = [
                inst for inst in instances
                if is_mature(inst.provisioned_at, now, ep_min, self.maturity_buffer_minutes)
            ]
            if not mature:
                logger.info(
                    f"[{group_name}] No mature instances for rule {rule.metric_name} "
                    f"(all {len(instances)} instances younger than {ep_min + self.maturity_buffer_minutes}min)"
                )
                results.append(RuleEval(rule, None))
                continue

            names = [vm_names[str(inst.instance_id)] for inst in mature if vm_names.get(str(inst.instance_id))]
            if not names:
                logger.warning(f"[{group_name}] Could not resolve VM names for rule {rule.metric_name}")
                results.append(RuleEval(rule, None))
                continue

            logger.info(
                f"[{group_name}] Rule '{rule.metric_name}': querying {len(names)} mature VMs "
                f"(skipped {len(instances) - len(mature)} fresh) for evaluation_period={ep_min}min"
            )
            try:
                value = await self.prometheus.average(build_query(rule.metric_name, names, ep_min))
            except Exception as e:
                logger.error(f"[{group_name}] Error querying metric '{rule.metric_name}': {e}")
                results.append(RuleEval(rule, None))
                continue

            evaluation = RuleEval(rule, value)
            logger.info(
                f"[{group_name}] Rule '{rule.metric_name}' {rule.comparison_operator} {rule.threshold}: "
                f"value={value:.2f}, triggered={evaluation.triggered}"
            )
            results.append(evaluation)

        return results

    async def _analyze_requests(self, group_name: str, rule, instances, vm_names: dict[str, str]) -> RuleEval:
        names = [vm_names[str(inst.instance_id)] for inst in instances if vm_names.get(str(inst.instance_id))]
        if not names:
            logger.warning(f"[{group_name}] Could not resolve VM names for rule {rule.metric_name}")
            return RuleEval(rule, None)
        try:
            value = await self.kubernetes.request_share(names, rule.metric_name)
        except Exception as e:
            logger.error(f"[{group_name}] Error reading '{rule.metric_name}' from Kubernetes: {e}")
            return RuleEval(rule, None)
        if value is None:
            logger.warning(f"[{group_name}] No Ready Kubernetes node among {len(names)} instance(s) for rule {rule.metric_name}")
            return RuleEval(rule, None)
        evaluation = RuleEval(rule, value)
        logger.info(
            f"[{group_name}] Rule '{rule.metric_name}' {rule.comparison_operator} {rule.threshold}: "
            f"value={value:.2f} over {len(names)} node(s), triggered={evaluation.triggered}"
        )
        return evaluation

    async def get_instance_loads(self, group_name: str, vm_names: dict[str, str], metric_name: str) -> dict[str, float]:
        """
        Current load per instance: {oVirt VM id: percent}, one Prometheus query for all VMs.
        Instances without data get 100% so they are not picked for removal first.
        """
        if not vm_names:
            return {}
        if is_request_metric(metric_name):
            try:
                shares = await self.kubernetes.node_shares(list(vm_names.values()), metric_name)
            except Exception as e:
                logger.warning(f"[{group_name}] Failed to get per-node requests: {e}")
                shares = {}
            return {instance_id: shares.get(name, 100.0) for instance_id, name in vm_names.items()}
        query = build_query(metric_name, list(vm_names.values()), INSTANCE_LOAD_WINDOW_MINUTES, by_domain=True)
        try:
            by_domain = await self.prometheus.by_label(query, "domain")
        except Exception as e:
            logger.warning(f"[{group_name}] Failed to get per-instance load: {e}")
            by_domain = {}

        loads = {instance_id: by_domain.get(name, 100.0) for instance_id, name in vm_names.items()}
        for instance_id, name in vm_names.items():
            logger.debug(f"[{group_name}] Instance {instance_id} ({name}): {loads[instance_id]:.1f}%")
        return loads
