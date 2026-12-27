import asyncio
import base64
import json
import logging
import ssl
import time
from urllib.parse import quote

import aiohttp

from ovirt_autoscaling import config
from ovirt_autoscaling.controller.policy import REQUEST_METRICS

logger = logging.getLogger(__name__)

SCALE_DOWN_DISABLED_ANNOTATION = "ovirt-autoscaling/scale-down-disabled"
RESOURCES = ("cpu", "memory")
PROTECTED_PV_PHASES = ("Bound", "Released")
NODE_NAME_KEYS = ("hostname", "nodename")

_BINARY = {"Ki": 2 ** 10, "Mi": 2 ** 20, "Gi": 2 ** 30, "Ti": 2 ** 40, "Pi": 2 ** 50, "Ei": 2 ** 60}
_DECIMAL = {"n": 1e-9, "u": 1e-6, "m": 1e-3, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12, "P": 1e15, "E": 1e18}


class KubernetesError(Exception):
    pass


def parse_quantity(value) -> float:
    text = str(value if value is not None else "").strip()
    if not text:
        return 0.0
    if text[-2:] in _BINARY:
        return float(text[:-2]) * _BINARY[text[-2:]]
    if text[-1] in _DECIMAL:
        return float(text[:-1]) * _DECIMAL[text[-1]]
    return float(text)


def _container_requests(container: dict) -> dict[str, float]:
    requests = (container.get("resources") or {}).get("requests") or {}
    return {resource: parse_quantity(requests.get(resource)) for resource in RESOURCES}


def pod_requests(pod: dict) -> dict[str, float]:
    spec = pod.get("spec") or {}
    app = dict.fromkeys(RESOURCES, 0.0)
    for container in spec.get("containers") or []:
        for resource, value in _container_requests(container).items():
            app[resource] += value
    sidecars = dict.fromkeys(RESOURCES, 0.0)
    init = dict.fromkeys(RESOURCES, 0.0)
    for container in spec.get("initContainers") or []:
        requests = _container_requests(container)
        for resource, value in requests.items():
            if container.get("restartPolicy") == "Always":
                sidecars[resource] += value
            else:
                init[resource] = max(init[resource], sidecars[resource] + value)
    overhead = spec.get("overhead") or {}
    return {
        resource: max(app[resource] + sidecars[resource], init[resource]) + parse_quantity(overhead.get(resource))
        for resource in RESOURCES
    }


def is_terminal(pod: dict) -> bool:
    return (pod.get("status") or {}).get("phase") in ("Succeeded", "Failed")


def is_daemonset_pod(pod: dict) -> bool:
    references = (pod.get("metadata") or {}).get("ownerReferences") or []
    return any(reference.get("kind") == "DaemonSet" for reference in references)


def is_mirror_pod(pod: dict) -> bool:
    return "kubernetes.io/config.mirror" in ((pod.get("metadata") or {}).get("annotations") or {})


def stays_on_node(pod: dict) -> bool:
    return is_daemonset_pod(pod) or is_mirror_pod(pod)


def needs_eviction(pod: dict) -> bool:
    return not (is_terminal(pod) or stays_on_node(pod))


def is_ready(node: dict) -> bool:
    for condition in (node.get("status") or {}).get("conditions") or []:
        if condition.get("type") == "Ready":
            return condition.get("status") == "True"
    return False


def allocatable(node: dict, resource: str) -> float:
    return parse_quantity(((node.get("status") or {}).get("allocatable") or {}).get(resource))


def requested(pods: list[dict], resource: str) -> float:
    return sum(pod_requests(pod)[resource] for pod in pods if not is_terminal(pod))


def request_share(usage: dict[str, tuple[dict, list[dict]]], resource: str) -> float | None:
    capacity = sum(allocatable(node, resource) for node, _ in usage.values())
    if capacity <= 0:
        return None
    return 100.0 * sum(requested(pods, resource) for _, pods in usage.values()) / capacity


def share_after_removal(usage: dict[str, tuple[dict, list[dict]]], removed: set[str], resource: str) -> float:
    capacity = 0.0
    total = 0.0
    for name, (node, pods) in usage.items():
        if name in removed:
            total += requested([pod for pod in pods if not stays_on_node(pod)], resource)
        else:
            capacity += allocatable(node, resource)
            total += requested(pods, resource)
    if capacity <= 0:
        return 0.0 if total <= 0 else float("inf")
    return 100.0 * total / capacity


def pv_node_names(pv: dict) -> set[str]:
    required = (((pv.get("spec") or {}).get("nodeAffinity") or {}).get("required") or {})
    names = set()
    for term in required.get("nodeSelectorTerms") or []:
        for expression in term.get("matchExpressions") or []:
            key = (expression.get("key") or "").lower()
            if expression.get("operator") == "In" and key.endswith(NODE_NAME_KEYS):
                names.update(expression.get("values") or [])
    return names


def scale_down_disabled(node: dict) -> bool:
    annotations = (node.get("metadata") or {}).get("annotations") or {}
    return str(annotations.get(SCALE_DOWN_DISABLED_ANNOTATION, "")).strip().lower() == "true"


# What the service does in a cluster (README, "Kubernetes node groups"): (group, resource,
# subresource, verb, name) checked with a SelfSubjectAccessReview
PERMISSIONS = (
    ("", "nodes", "", "get", None),
    ("", "nodes", "", "patch", None),
    ("", "nodes", "", "delete", None),
    ("", "pods", "", "list", None),
    ("", "persistentvolumes", "", "list", None),
    ("", "pods", "eviction", "create", None),
    ("", "namespaces", "", "get", "kube-system"),
)


def permission_name(permission) -> str:
    group, resource, subresource, verb, name = permission
    what = f"{resource}/{subresource}" if subresource else resource
    return f"{verb} {what}" + (f" {name}" if name else "") + (f" ({group})" if group else "")


class ClusterMismatch(KubernetesError):
    """Another cluster answers at the address: the UID of kube-system is not the remembered one"""


class KubernetesClient:
    def __init__(self, url: str | None = None, token: str | None = None, ca_data: str | None = None,
                 timeout: int | None = None, expected_uid: str | None = None, name: str | None = None,
                 on_uid=None):
        self.url = (url if url is not None else config.K8S_API_URL or "").rstrip("/")
        self.token = token if token is not None else config.K8S_TOKEN
        self.ca_data = ca_data if ca_data is not None else config.K8S_CA_DATA
        self.timeout = timeout or config.K8S_TIMEOUT
        # the cluster it must be: the UID of kube-system, checked once before the first request;
        # without one, on_uid(uid) remembers the UID seen first and returns the one to expect
        self.expected_uid = expected_uid
        self.on_uid = on_uid
        self.name = name or "[KUBERNETES]"
        self._uid_checked = expected_uid is None and on_uid is None
        self._uid_checked_at = 0.0
        self._uid_lock = asyncio.Lock()
        self.mismatch: str | None = None
        self._session: aiohttp.ClientSession | None = None
        # requests under way; a retired client closes its session when none is left
        self._active = 0
        self._retired = False

    @property
    def configured(self) -> bool:
        return bool(self.url and self.token)

    def _ssl_context(self) -> ssl.SSLContext:
        if self.ca_data:
            return ssl.create_default_context(cadata=base64.b64decode(self.ca_data).decode())
        return ssl.create_default_context()

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ssl=self._ssl_context()),
                timeout=aiohttp.ClientTimeout(total=self.timeout),
                headers={"Authorization": f"Bearer {self.token}", "Accept": "application/json"},
            )
        return self._session

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()

    async def retire(self):
        """No longer handed out (the connection changed): close once the requests under way end"""
        self._retired = True
        if not self._active:
            await self.close()

    async def _request(self, method: str, path: str, *, params: dict | None = None, body: dict | None = None,
                       content_type: str = "application/json", check_uid: bool = True) -> tuple[int, dict]:
        if not self.configured:
            raise KubernetesError(f"{self.name}: the API address or the token is not set")
        if self.mismatch:
            raise ClusterMismatch(self.mismatch)
        if check_uid and self._uid_stale(method):
            await self._check_uid(method)
        headers = {"Content-Type": content_type} if body is not None else None
        data = json.dumps(body) if body is not None else None
        self._active += 1
        try:
            # no redirects: the token must not go to another address
            async with self._get_session().request(
                method, f"{self.url}{path}", params=params, data=data, headers=headers, allow_redirects=False
            ) as resp:
                text = await resp.text()
                try:
                    payload = json.loads(text) if text else {}
                except ValueError:
                    payload = {"message": text[:200]}
                return resp.status, payload
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            raise KubernetesError(f"{method} {path}: {e!r}") from e
        finally:
            self._active -= 1
            if self._retired and not self._active:
                await self.close()

    @staticmethod
    def _fail(what: str, status: int, payload: dict) -> KubernetesError:
        return KubernetesError(f"{what}: HTTP {status} {payload.get('message', '')}".strip())

    async def kube_system_uid(self) -> str | None:
        """The UID of the namespace kube-system, which tells one cluster from another; None: not allowed"""
        status, payload = await self._request("GET", "/api/v1/namespaces/kube-system", check_uid=False)
        if status == 403:
            return None
        if status != 200:
            raise self._fail("namespace kube-system", status, payload)
        return (payload.get("metadata") or {}).get("uid")

    def _uid_stale(self, method: str) -> bool:
        """
        The UID is checked before the first request, and again before a request that changes
        something (cordon, eviction, deletion) once the last check is [KUBERNETES]
        check-interval old: another cluster at the same address must not get it
        """
        if not self._uid_checked:
            return True
        return (method != "GET" and self.expected_uid is not None
                and time.monotonic() - self._uid_checked_at >= config.K8S_CHECK_INTERVAL)

    async def _check_uid(self, method: str = "GET") -> None:
        """Is this still the cluster it was?"""
        async with self._uid_lock:
            if not self._uid_stale(method):
                return
            uid = await self.kube_system_uid()
            if uid is not None and self.expected_uid is None:
                # the first connection: remember the cluster
                self.expected_uid = await self.on_uid(uid) if self.on_uid else uid
            if uid is None:
                if not self._uid_checked:
                    logger.warning(f"[k8s:{self.name}] The UID of kube-system cannot be read (forbidden): "
                                   "the cluster is not checked")
            elif uid != self.expected_uid:
                self.mismatch = (f"{self.name}: another cluster answers at {self.url} "
                                 f"(kube-system {uid}, expected {self.expected_uid})")
                raise ClusterMismatch(self.mismatch)
            self._uid_checked = True
            self._uid_checked_at = time.monotonic()

    async def version(self) -> str | None:
        status, payload = await self._request("GET", "/version", check_uid=False)
        if status != 200:
            raise self._fail("version", status, payload)
        return payload.get("gitVersion")

    async def missing_permissions(self) -> list[str] | None:
        """The rights of PERMISSIONS the token lacks; None: they cannot be checked"""
        async def review(permission):
            group, resource, subresource, verb, name = permission
            attributes = {"group": group, "resource": resource, "verb": verb}
            if subresource:
                attributes["subresource"] = subresource
            if name:
                attributes["name"] = name
            status, payload = await self._request(
                "POST", "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", check_uid=False,
                body={"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview",
                      "spec": {"resourceAttributes": attributes}},
            )
            if status not in (200, 201):
                return None
            return bool((payload.get("status") or {}).get("allowed"))

        results = await asyncio.gather(*(review(permission) for permission in PERMISSIONS))
        if any(result is None for result in results):
            return None
        return [permission_name(p) for p, allowed in zip(PERMISSIONS, results) if not allowed]

    async def check(self) -> dict:
        """
        What the cluster is like now, as kubernetes_cluster records it: status (Ready,
        Unreachable, Unauthorized, Forbidden, Mismatch), status_reason, kubernetes_version,
        cluster_uid, missing_permissions
        """
        result = {"status": "Ready", "status_reason": None, "kubernetes_version": None, "cluster_uid": None,
                  "missing_permissions": []}
        try:
            status, payload = await self._request("GET", "/version", check_uid=False)
            if status == 401:
                return {**result, "status": "Unauthorized", "status_reason": "The token is not accepted (HTTP 401)"}
            if status != 200:
                # /version is open to every authenticated user: anything else is a broken API
                return {**result, "status": "Unreachable",
                        "status_reason": f"/version: HTTP {status} {payload.get('message', '')}".strip()}
            result["kubernetes_version"] = payload.get("gitVersion")
            uid = await self.kube_system_uid()
            result["cluster_uid"] = uid
            if uid is not None and self.expected_uid and uid != self.expected_uid:
                return {**result, "status": "Mismatch",
                        "status_reason": f"Another cluster answers at {self.url}: kube-system is {uid}, "
                                         f"expected {self.expected_uid}"}
            missing = await self.missing_permissions()
        except KubernetesError as e:
            return {**result, "status": "Unreachable", "status_reason": str(e)}
        if missing is None:
            return {**result, "status_reason": "The rights of the token could not be checked "
                                               "(SelfSubjectAccessReview is not allowed)"}
        if missing:
            return {**result, "status": "Forbidden", "missing_permissions": missing,
                    "status_reason": "The token lacks: " + ", ".join(missing)}
        return result

    async def get_node(self, name: str) -> dict | None:
        status, payload = await self._request("GET", f"/api/v1/nodes/{quote(name, safe='')}")
        if status == 404:
            return None
        if status != 200:
            raise self._fail(f"node {name}", status, payload)
        return payload

    async def pods_on_node(self, name: str) -> list[dict]:
        selector = f"spec.nodeName={name},status.phase!=Succeeded,status.phase!=Failed"
        status, payload = await self._request("GET", "/api/v1/pods", params={"fieldSelector": selector})
        if status != 200:
            raise self._fail(f"pods on {name}", status, payload)
        return payload.get("items") or []

    async def node_usage(self, names: list[str]) -> dict[str, tuple[dict, list[dict]]]:
        nodes = await asyncio.gather(*(self.get_node(name) for name in names))
        ready = {name: node for name, node in zip(names, nodes) if node is not None and is_ready(node)}
        pods = await asyncio.gather(*(self.pods_on_node(name) for name in ready))
        return {name: (ready[name], node_pods) for name, node_pods in zip(ready, pods)}

    async def request_share(self, names: list[str], metric_name: str) -> float | None:
        return request_share(await self.node_usage(names), REQUEST_METRICS[metric_name])

    async def node_shares(self, names: list[str], metric_name: str) -> dict[str, float]:
        resource = REQUEST_METRICS[metric_name]
        shares = {}
        for name, entry in (await self.node_usage(names)).items():
            share = request_share({name: entry}, resource)
            if share is not None:
                shares[name] = share
        return shares

    async def protected_nodes(self, names: list[str]) -> dict[str, str]:
        nodes = await asyncio.gather(*(self.get_node(name) for name in names))
        status, payload = await self._request("GET", "/api/v1/persistentvolumes")
        if status != 200:
            raise self._fail("persistent volumes", status, payload)
        wanted = set(names)
        volumes: dict[str, str] = {}
        for pv in payload.get("items") or []:
            if (pv.get("status") or {}).get("phase") not in PROTECTED_PV_PHASES:
                continue
            for node_name in pv_node_names(pv) & wanted:
                volumes.setdefault(node_name, (pv.get("metadata") or {}).get("name", "?"))
        reasons = {}
        for name, node in zip(names, nodes):
            if node is not None and scale_down_disabled(node):
                reasons[name] = f"annotation {SCALE_DOWN_DISABLED_ANNOTATION}=true"
            elif name in volumes:
                reasons[name] = f"local volume {volumes[name]}"
        return reasons

    async def set_unschedulable(self, name: str, unschedulable: bool) -> bool:
        try:
            status, payload = await self._request(
                "PATCH", f"/api/v1/nodes/{quote(name, safe='')}",
                body={"spec": {"unschedulable": unschedulable}},
                content_type="application/merge-patch+json",
            )
        except KubernetesError as e:
            logger.warning(f"[k8s:{name}] Could not {'cordon' if unschedulable else 'uncordon'} the node: {e}")
            return False
        if status in (200, 404):
            return True
        logger.warning(
            f"[k8s:{name}] Could not {'cordon' if unschedulable else 'uncordon'} the node: "
            f"HTTP {status} {payload.get('message', '')}"
        )
        return False

    async def evict(self, pod: dict) -> bool:
        meta = pod.get("metadata") or {}
        namespace, name = meta.get("namespace", ""), meta.get("name", "")
        status, payload = await self._request(
            "POST",
            f"/api/v1/namespaces/{quote(namespace, safe='')}/pods/{quote(name, safe='')}/eviction",
            body={"apiVersion": "policy/v1", "kind": "Eviction", "metadata": {"name": name, "namespace": namespace}},
        )
        if status in (200, 201, 404):
            return True
        if status == 429:
            return False
        raise self._fail(f"eviction of {namespace}/{name}", status, payload)

    async def drain_step(self, name: str) -> int:
        node = await self.get_node(name)
        if node is None:
            return 0
        if not (node.get("spec") or {}).get("unschedulable") and not await self.set_unschedulable(name, True):
            raise KubernetesError(f"node {name} could not be cordoned")
        pods = [pod for pod in await self.pods_on_node(name) if needs_eviction(pod)]
        blocked = []
        for pod in pods:
            meta = pod.get("metadata") or {}
            if meta.get("deletionTimestamp"):
                continue
            if not await self.evict(pod):
                blocked.append(f"{meta.get('namespace')}/{meta.get('name')}")
        if blocked:
            logger.info(f"[k8s:{name}] Eviction blocked by a disruption budget: {', '.join(blocked)}")
        return len(pods)

    async def delete_node(self, name: str) -> bool:
        try:
            status, payload = await self._request("DELETE", f"/api/v1/nodes/{quote(name, safe='')}")
        except KubernetesError as e:
            logger.warning(f"[k8s:{name}] Could not delete the Node object: {e}")
            return False
        if status in (200, 202, 404):
            return True
        logger.warning(f"[k8s:{name}] Could not delete the Node object: HTTP {status} {payload.get('message', '')}")
        return False
