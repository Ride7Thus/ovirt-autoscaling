"""
Client of ovirt-provider-ovn: the Octavia v2 API (pools, members) and the networking API
(ports, subnets, networks, security groups), found in the catalog of its Keystone v2.0.

The provider takes an engine user and password at POST /v2.0/tokens and answers an engine SSO
token with the service catalog. Requests with an expired token answer 401: the client then
gets a new one once. The provider applies every change before it answers
(provisioning_status is always ACTIVE), so nothing is polled.

Members the service creates carry the tags ovirt-autoscaling, asg:<group id> and
instance:<VM id>: the controller only ever touches members with its tags.
"""
import asyncio
import logging
import ssl
import time
from datetime import datetime, timezone

import aiohttp

from ovirt_autoscaling import telemetry

logger = logging.getLogger(__name__)

TAG = "ovirt-autoscaling"
HEADERS = {"Accept": "application/json", "Content-Type": "application/json"}
# A token is renewed this long before its expiry
TOKEN_MARGIN = 60


def group_tag(group_id) -> str:
    return f"asg:{group_id}"


def instance_tag(vm_id) -> str:
    return f"instance:{vm_id}"


class ProviderError(Exception):
    """The provider refused a request (status is its HTTP status) or could not be reached (status None)"""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status

    @property
    def not_found(self) -> bool:
        return self.status == 404


def _versioned(url: str, version: str) -> str:
    url = url.rstrip("/")
    return url if url.endswith(f"/{version}") or url.endswith(f"/{version}.0") else f"{url}/{version}"


def _parse_expires(value) -> float | None:
    """Monotonic deadline of a token from its 'expires' (UTC, ...Z), None: does not expire"""
    if not value:
        return None
    try:
        expires = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return time.monotonic() + (expires - datetime.now(timezone.utc)).total_seconds() - TOKEN_MARGIN


class ProviderClient:
    def __init__(self, keystone_url: str | None, username: str | None, password: str | None,
                 ca_file: str | None, timeout: float = 30):
        self.keystone_url = keystone_url.rstrip("/") if keystone_url else None
        self.username = username
        self.password = password
        self.ca_file = ca_file
        self.timeout = timeout
        self._session: aiohttp.ClientSession | None = None
        self._token: str | None = None
        self._token_until: float | None = None
        self._endpoints: dict[str, str] = {}
        self._lock = asyncio.Lock()

    @classmethod
    def from_config(cls) -> "ProviderClient":
        from ovirt_autoscaling import config

        s = config.lb_settings()
        return cls(s["keystone_url"], s["username"], s["password"], s["ca_file"], config.LB_TIMEOUT)

    @property
    def configured(self) -> bool:
        return bool(self.keystone_url and self.username and self.password)

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            context = ssl.create_default_context(cafile=self.ca_file) if self.ca_file else None
            self._session = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ssl=context) if context else None,
                timeout=aiohttp.ClientTimeout(total=self.timeout),
            )
        return self._session

    async def close(self):
        if self._session is not None and not self._session.closed:
            await self._session.close()

    # ------------------------------------------------------------------
    # Keystone
    # ------------------------------------------------------------------

    async def _authenticate(self):
        if not self.configured:
            raise ProviderError("The load balancers are not configured: set [LOAD_BALANCING] keystone-url "
                                "(or [OVIRT] url) and the account")
        body = {"auth": {"passwordCredentials": {"username": self.username, "password": self.password}}}
        data = await self._send("POST", f"{self.keystone_url}/tokens", body, token=None)
        access = (data or {}).get("access") or {}
        token = (access.get("token") or {}).get("id")
        if not token:
            raise ProviderError("The provider answered no token")
        endpoints = {}
        for service in access.get("serviceCatalog") or []:
            urls = [e.get("publicURL") for e in service.get("endpoints") or [] if e.get("publicURL")]
            if urls and service.get("type"):
                endpoints[service["type"]] = urls[0]
        if "load-balancer" not in endpoints:
            raise ProviderError("The catalog of the provider has no load-balancer endpoint: "
                                "is [PROVIDER] octavia-port of ovirt-provider-ovn 0?")
        self._token, self._endpoints = token, endpoints
        self._token_until = _parse_expires((access.get("token") or {}).get("expires"))

    async def _valid_token(self, renew: bool = False) -> str:
        async with self._lock:
            expired = self._token_until is not None and time.monotonic() >= self._token_until
            if renew or self._token is None or expired:
                await self._authenticate()
            return self._token

    def _url(self, service: str, path: str) -> str:
        if service == "load-balancer":
            return _versioned(self._endpoints["load-balancer"], "v2") + path
        base = self._endpoints.get("network")
        if not base:
            raise ProviderError("The catalog of the provider has no network endpoint")
        return _versioned(base, "v2.0") + path

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    async def _send(self, method: str, url: str, body: dict | None, token: str | None, params: dict | None = None,
                    expected: tuple[int, ...] = (404,)):
        """`expected`: statuses that are answers, not errors of the provider (telemetry)"""
        headers = dict(HEADERS)
        if token:
            headers["X-Auth-Token"] = token
        try:
            with telemetry.request(telemetry.PROVIDER, expected=lambda e: getattr(e, "status", None) in expected):
                async with self._get_session().request(method, url, json=body, params=params, headers=headers) as r:
                    text = await r.text()
                    if r.status >= 400:
                        raise ProviderError(f"{method} {url.split('?')[0]}: HTTP {r.status} {_message(text)}", r.status)
                    if not text:
                        return None
                    try:
                        return await r.json(content_type=None)
                    except ValueError:
                        raise ProviderError(f"{method} {url}: the provider answered no JSON", r.status) from None
        except aiohttp.ClientError as e:
            raise ProviderError(f"Cannot reach ovirt-provider-ovn: {e}") from e
        except asyncio.TimeoutError:
            raise ProviderError(f"ovirt-provider-ovn did not answer within {self.timeout}s") from None

    async def _call(self, method: str, service: str, path: str, body: dict | None = None,
                    params: dict | None = None):
        token = await self._valid_token()
        try:
            # 401: the token expired, a new one is asked for
            return await self._send(method, self._url(service, path), body, token, params, expected=(401, 404))
        except ProviderError as e:
            if e.status != 401:
                raise
        token = await self._valid_token(renew=True)
        return await self._send(method, self._url(service, path), body, token, params)

    # ------------------------------------------------------------------
    # Octavia
    # ------------------------------------------------------------------

    async def get_pool(self, pool_id) -> dict:
        return (await self._call("GET", "load-balancer", f"/lbaas/pools/{pool_id}"))["pool"]

    async def get_loadbalancer(self, loadbalancer_id) -> dict:
        return (await self._call("GET", "load-balancer", f"/lbaas/loadbalancers/{loadbalancer_id}"))["loadbalancer"]

    async def list_members(self, pool_id, tags: list[str]) -> list[dict]:
        data = await self._call("GET", "load-balancer", f"/lbaas/pools/{pool_id}/members",
                                params={"tags": ",".join(tags)})
        return data["members"]

    async def create_member(self, pool_id, *, address: str, protocol_port: int, subnet_id: str | None,
                            name: str, tags: list[str], admin_state_up: bool = True) -> dict:
        member = {"name": name, "address": address, "protocol_port": protocol_port, "tags": tags,
                  "admin_state_up": admin_state_up}
        if subnet_id:
            member["subnet_id"] = str(subnet_id)
        return (await self._call("POST", "load-balancer", f"/lbaas/pools/{pool_id}/members",
                                 {"member": member}))["member"]

    async def update_member(self, pool_id, member_id, *, admin_state_up: bool) -> dict:
        return (await self._call("PUT", "load-balancer", f"/lbaas/pools/{pool_id}/members/{member_id}",
                                 {"member": {"admin_state_up": admin_state_up}}))["member"]

    async def delete_member(self, pool_id, member_id) -> bool:
        """False when the member (or its pool) is gone already"""
        try:
            await self._call("DELETE", "load-balancer", f"/lbaas/pools/{pool_id}/members/{member_id}")
            return True
        except ProviderError as e:
            if e.not_found:
                return False
            raise

    # ------------------------------------------------------------------
    # Networking
    # ------------------------------------------------------------------

    async def ports_of_device(self, device_id) -> list[dict]:
        """Ports of a vNIC: the engine creates them with device_id = the id of the vNIC"""
        return (await self._call("GET", "network", "/ports", params={"device_id": str(device_id)}))["ports"]

    async def get_subnet(self, subnet_id) -> dict:
        return (await self._call("GET", "network", f"/subnets/{subnet_id}"))["subnet"]

    async def get_network(self, network_id) -> dict:
        return (await self._call("GET", "network", f"/networks/{network_id}"))["network"]

    async def networks_named(self, name: str) -> list[dict]:
        """The engine names an external network after the network of the provider it imported"""
        return (await self._call("GET", "network", "/networks", params={"name": name}))["networks"]

    async def get_security_group(self, security_group_id) -> dict:
        return (await self._call("GET", "network", f"/security-groups/{security_group_id}"))["security_group"]

    async def set_port_security_groups(self, port_id, security_group_ids: list[str]) -> dict:
        return (await self._call("PUT", "network", f"/ports/{port_id}",
                                 {"port": {"security_groups": list(security_group_ids)}}))["port"]


def _message(text: str) -> str:
    """The error text of a provider answer: NeutronError.message, faultstring or the body"""
    import json

    try:
        data = json.loads(text)
    except ValueError:
        return text[:200]
    if isinstance(data, dict):
        for key in ("NeutronError", "error"):
            if isinstance(data.get(key), dict) and data[key].get("message"):
                return data[key]["message"]
        for key in ("faultstring", "message", "description"):
            if isinstance(data.get(key), str):
                return data[key]
    return text[:200]
