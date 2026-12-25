import asyncio
import logging
import time
import urllib.parse
from typing import Dict, Optional, Tuple

import aiohttp
from aiohttp.resolver import ThreadedResolver

import config

logger = logging.getLogger(__name__)

# Jenkins offline message; agents are brought back online only if they carry it
OFFLINE_MESSAGE = "Autoscaler: VM being removed"
OFFLINE_MARKER = "Autoscaler:"


class JobChecker:
    """
    Universal job checker for GitLab runners and Jenkins agents
    Detects worker type by hostname pattern
    """

    def __init__(self):
        self.request_timeout = config.JOB_CHECK_TIMEOUT
        self.gitlab_metrics_port = config.GITLAB_RUNNER_METRICS_PORT

        # Jenkins master API credentials
        self.jenkins_url = config.JENKINS_URL
        self.jenkins_user = config.JENKINS_USER
        self.jenkins_token = config.JENKINS_TOKEN

        if not self._jenkins_configured():
            logger.warning(
                "[job_checker] Jenkins credentials not configured - "
                "Jenkins agent job checking will be disabled"
            )

        # One HTTP session for all requests, created lazily inside the running loop
        self._session: Optional[aiohttp.ClientSession] = None

        # Cache for worker types: {instance_id: 'gitlab'|'jenkins'|'generic'}
        self._worker_type_cache: Dict[str, str] = {}

        # Jenkins nodes cache to avoid hammering Jenkins API
        self._jenkins_cache_ttl = config.JENKINS_NODES_CACHE_TTL
        self._jenkins_nodes_cache = None
        self._jenkins_nodes_cache_ts = 0.0
        self._jenkins_cache_lock = asyncio.Lock()

    def _jenkins_configured(self) -> bool:
        return all([self.jenkins_url, self.jenkins_user, self.jenkins_token])

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(resolver=ThreadedResolver(), ssl=False),
                timeout=aiohttp.ClientTimeout(total=self.request_timeout),
            )
        return self._session

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()

    def _jenkins_auth(self) -> aiohttp.BasicAuth:
        return aiohttp.BasicAuth(self.jenkins_user, self.jenkins_token)

    def _detect_worker_type_by_hostname(self, hostname: str) -> str:
        """
        Detect worker type by hostname pattern

        Returns:
            'jenkins' if hostname contains 'jenkins-agent'
            'gitlab' if hostname contains 'runner' or 'runners'
            'generic' otherwise (no job checking needed)
        """
        hostname_lower = hostname.lower()

        if 'jenkins-agent' in hostname_lower:
            return 'jenkins'
        elif 'runner' in hostname_lower:
            return 'gitlab'
        else:
            return 'generic'

    def _is_jenkins_agents_host(self, hostname: str) -> bool:
        """Check if hostname is jenkins-agents multi-container host"""
        return "jenkins-agent" in hostname.lower()

    async def get_active_jobs(
        self,
        instance_id: str,
        hostname: str,
        ip_address: Optional[str] = None
    ) -> Tuple[Optional[int], str]:
        """
        Get number of active jobs on instance

        Returns:
            Tuple of (active_jobs_count, worker_type)
            active_jobs_count is None if check failed (treat as busy)
            worker_type is 'gitlab', 'jenkins', or 'generic'
        """
        target = ip_address if ip_address else hostname

        worker_type = self._worker_type_cache.get(instance_id)
        if worker_type is None:
            worker_type = self._detect_worker_type_by_hostname(hostname)
            self._worker_type_cache[instance_id] = worker_type
            logger.info(f"[job_checker:{hostname}] Detected worker type: {worker_type}")

        if worker_type == 'gitlab':
            return await self._check_gitlab_runner(target, hostname), 'gitlab'
        if worker_type == 'jenkins':
            return await self._check_jenkins_agent(hostname), 'jenkins'
        # Generic instance - no job checking needed, always free
        return 0, 'generic'

    def forget(self, instance_id: str):
        self._worker_type_cache.pop(instance_id, None)

    async def _check_gitlab_runner(self, target: str, hostname: str) -> Optional[int]:
        """
        Check GitLab runner metrics endpoint

        GitLab runner exposes Prometheus metrics at :9252/metrics
        Metric: gitlab_runner_jobs{state="running"}
        """
        url = f"http://{target}:{self.gitlab_metrics_port}/metrics"

        try:
            async with self._get_session().get(url) as response:
                if response.status != 200:
                    logger.warning(
                        f"[job_checker:{hostname}] GitLab metrics endpoint "
                        f"returned status {response.status}"
                    )
                    return None

                text = await response.text()

            # Verify it's actually GitLab runner metrics
            if 'gitlab_runner' not in text:
                logger.warning(f"[job_checker:{hostname}] No gitlab_runner metrics found")
                return None

            running_jobs = parse_gitlab_running_jobs(text)
            logger.info(f"[job_checker:{hostname}] GitLab runner: {running_jobs} active jobs")
            return running_jobs

        except asyncio.TimeoutError:
            logger.warning(f"[job_checker:{hostname}] GitLab connection timeout")
            return None
        except aiohttp.ClientError as e:
            logger.warning(f"[job_checker:{hostname}] GitLab connection error: {e}")
            return None
        except Exception as e:
            logger.error(f"[job_checker:{hostname}] Error checking GitLab runner: {e}")
            return None

    async def _fetch_jenkins_nodes(self, fresh: bool = False) -> Optional[list]:
        """
        Fetch all Jenkins nodes with caching (JENKINS_NODES_CACHE_TTL).
        fresh=True bypasses the cache: used before changing node state.
        """
        if not self._jenkins_configured():
            return None

        def cache_valid():
            return (
                not fresh
                and self._jenkins_nodes_cache is not None
                and (time.time() - self._jenkins_nodes_cache_ts) < self._jenkins_cache_ttl
            )

        if cache_valid():
            return self._jenkins_nodes_cache

        async with self._jenkins_cache_lock:
            if cache_valid():
                return self._jenkins_nodes_cache

            # Fetch minimal required fields to reduce payload size
            tree = "computer[displayName,offline,temporarilyOffline,offlineCauseReason,executors[currentExecutable]]"
            encoded_tree = urllib.parse.quote(tree, safe='[]=,')
            url = f"{self.jenkins_url.rstrip('/')}/computer/api/json?tree={encoded_tree}"

            try:
                async with self._get_session().get(url, auth=self._jenkins_auth()) as response:
                    if response.status != 200:
                        logger.warning(
                            f"[job_checker] Jenkins nodes list fetch failed: "
                            f"status={response.status}"
                        )
                        return None
                    payload = await response.json()

                nodes = payload.get("computer", []) if isinstance(payload, dict) else []
                self._jenkins_nodes_cache = nodes
                self._jenkins_nodes_cache_ts = time.time()

                logger.debug(f"[job_checker] Fetched {len(nodes)} Jenkins nodes (cached for {self._jenkins_cache_ttl}s)")
                return nodes

            except (asyncio.TimeoutError, aiohttp.ClientError) as e:
                logger.warning(f"[job_checker] Jenkins nodes fetch error: {e}")
                return None
            except Exception as e:
                logger.error(f"[job_checker] Error fetching Jenkins nodes: {e}")
                return None

    def _invalidate_jenkins_cache(self):
        self._jenkins_nodes_cache = None

    @staticmethod
    def _matching_nodes(nodes: list, hostname: str) -> list:
        """Agents of a jenkins-agents host are named '<hostname>-<n>'"""
        prefix = hostname.split('.')[0] + "-"
        return [n for n in nodes if str(n.get("displayName", "")).startswith(prefix)]

    async def _check_jenkins_agent(self, node_name: str) -> Optional[int]:
        """
        Number of busy executors of the agents running on a VM, or None if the check failed.

        Offline agents are counted too: a drained (temporarily offline) agent
        keeps running the builds it already started.
        """
        if not self._jenkins_configured():
            return None

        # Multi-container jenkins-agents hosts: aggregate by prefix
        if self._is_jenkins_agents_host(node_name):
            nodes = await self._fetch_jenkins_nodes()

            if nodes is None:
                logger.warning(f"[job_checker:{node_name}] Could not fetch Jenkins nodes for prefix match")
                return None  # Safe default: treat as busy

            matched_nodes = self._matching_nodes(nodes, node_name)
            if not matched_nodes:
                logger.warning(
                    f"[job_checker:{node_name}] No Jenkins nodes matched prefix '{node_name.split('.')[0]}-' "
                    f"(checked {len(nodes)} total nodes)"
                )
                return None  # Safe default: treat as busy

            busy_executors = sum(count_busy_executors(node) for node in matched_nodes)
            offline_nodes = sum(1 for node in matched_nodes if node.get("offline", False))
            logger.info(
                f"[job_checker:{node_name}] Jenkins agents: "
                f"{busy_executors} busy executors across {len(matched_nodes)} nodes "
                f"({offline_nodes} offline)"
            )
            return busy_executors

        # Regular single-node Jenkins: direct lookup (legacy behavior)
        node_variants = [node_name, node_name.split('.')[0]]

        for variant in dict.fromkeys(node_variants):
            url = f"{self.jenkins_url.rstrip('/')}/computer/{urllib.parse.quote(variant, safe='')}/api/json"
            try:
                async with self._get_session().get(url, auth=self._jenkins_auth()) as response:
                    if response.status == 404:
                        continue
                    if response.status != 200:
                        logger.warning(
                            f"[job_checker:{variant}] Jenkins API returned status {response.status}"
                        )
                        continue
                    data = await response.json()

                busy_executors = count_busy_executors(data)
                logger.info(
                    f"[job_checker:{variant}] Jenkins node: "
                    f"{busy_executors}/{len(data.get('executors') or [])} executors busy"
                    f"{' (offline)' if data.get('offline') else ''}"
                )
                return busy_executors

            except (asyncio.TimeoutError, aiohttp.ClientError) as e:
                logger.warning(f"[job_checker:{variant}] Could not reach Jenkins API: {e}")
                continue
            except Exception as e:
                logger.error(f"[job_checker:{variant}] Error checking Jenkins node: {e}")
                continue

        logger.warning(f"[job_checker:{node_name}] Could not find Jenkins node")
        return None

    async def _toggle_offline(self, node_name: str) -> bool:
        url = f"{self.jenkins_url.rstrip('/')}/computer/{urllib.parse.quote(node_name, safe='')}/toggleOffline"
        try:
            async with self._get_session().post(
                url,
                auth=self._jenkins_auth(),
                data={"offlineMessage": OFFLINE_MESSAGE}
            ) as response:
                if response.status in (200, 302):  # 302 redirect is success
                    return True
                logger.warning(f"[job_checker:{node_name}] toggleOffline failed: status={response.status}")
                return False
        except Exception as e:
            logger.error(f"[job_checker:{node_name}] toggleOffline error: {e}")
            return False

    async def _set_jenkins_agents_offline(self, hostname: str, offline: bool) -> bool:
        """
        Put the Jenkins agents of a jenkins-agents host into the wanted state.
        Only nodes not already in that state are toggled (toggleOffline is not idempotent).
        Nodes taken offline by someone else are never brought back online.
        """
        if not self._is_jenkins_agents_host(hostname):
            return True  # Nothing to do for GitLab runners and generic VMs

        action = "disable" if offline else "enable"
        if not self._jenkins_configured():
            logger.warning(f"[job_checker:{hostname}] Cannot {action} agents - Jenkins not configured")
            return False

        nodes = await self._fetch_jenkins_nodes(fresh=True)
        if nodes is None:
            logger.error(f"[job_checker:{hostname}] Cannot {action} agents - failed to fetch nodes")
            return False

        matched = self._matching_nodes(nodes, hostname)
        if not matched:
            logger.warning(f"[job_checker:{hostname}] No agents found matching prefix {hostname.split('.')[0]}-")
            return True

        ok = 0
        for node in matched:
            node_name = node.get("displayName")
            temporarily_offline = node.get("temporarilyOffline", node.get("offline", False))

            if offline and temporarily_offline:
                ok += 1
                continue
            if not offline:
                if not temporarily_offline:
                    ok += 1
                    continue
                reason = node.get("offlineCauseReason")
                if reason is not None and OFFLINE_MARKER not in reason:
                    logger.info(f"[job_checker:{hostname}] Agent {node_name} was taken offline manually, leaving it")
                    ok += 1
                    continue

            if await self._toggle_offline(node_name):
                ok += 1
                logger.info(f"[job_checker:{hostname}] {'Disabled' if offline else 'Enabled'} agent {node_name}")

        self._invalidate_jenkins_cache()
        logger.info(f"[job_checker:{hostname}] {action}d {ok}/{len(matched)} agents")
        return ok == len(matched)

    async def disable_jenkins_agents(self, hostname: str) -> bool:
        """Take the agents of a VM offline so no new builds land on it before deletion"""
        return await self._set_jenkins_agents_offline(hostname, offline=True)

    async def enable_jenkins_agents(self, hostname: str) -> bool:
        """Bring back the agents we disabled when a drain is cancelled"""
        return await self._set_jenkins_agents_offline(hostname, offline=False)

    async def check_multiple_instances(
        self,
        targets: list[tuple[str, str]]
    ) -> Dict[str, Tuple[Optional[int], str]]:
        """
        Check jobs on multiple instances in parallel

        Args:
            targets: list of (oVirt instance id, hostname)

        Returns:
            Dict mapping instance_id -> (active_jobs_count, worker_type)
            Missing keys mean check failed completely (treat as busy)
        """
        logger.info(f"[job_checker] Checking {len(targets)} instances")

        results = await asyncio.gather(
            *(self.get_active_jobs(instance_id, hostname) for instance_id, hostname in targets),
            return_exceptions=True
        )

        job_data = {}
        for (instance_id, hostname), result in zip(targets, results):
            if isinstance(result, Exception):
                logger.error(f"[job_checker:{hostname}] Error checking instance: {result}")
                continue
            job_data[instance_id] = result

        logger.info(f"[job_checker] Job check completed: {len(job_data)}/{len(targets)} instances responded")
        return job_data


def parse_gitlab_running_jobs(text: str) -> int:
    """Sum of gitlab_runner_jobs{state="running"} in Prometheus text format"""
    running_jobs = 0
    for line in text.split('\n'):
        if line.startswith('#'):
            continue
        if 'gitlab_runner_jobs{' in line and 'state="running"' in line:
            try:
                running_jobs += int(float(line.split()[-1]))
            except (ValueError, IndexError):
                pass
    return running_jobs


def count_busy_executors(node: dict) -> int:
    return sum(1 for executor in (node.get("executors") or []) if executor.get("currentExecutable"))
