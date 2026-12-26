"""
The client of ovirt-provider-ovn (ovirt_autoscaling.lb) against a fake provider on aioresponses:
Keystone v2.0 tokens and catalog, the Octavia members API and the ports. Every request body is
checked against the Octavia contract of the provider (tests/contracts/load-balancer-v2.yaml).
"""
import asyncio
import re
import uuid
from pathlib import Path

import pytest
from aioresponses import CallbackResult, aioresponses

from ovirt_autoscaling.lb import TAG, ProviderClient, ProviderError, group_tag, instance_tag

yaml = pytest.importorskip("yaml")
jsonschema = pytest.importorskip("jsonschema")

KEYSTONE = "https://engine.test:35357/v2.0"
OCTAVIA = "https://engine.test:9876/"
NETWORK = "https://engine.test:9696/"
POOL = str(uuid.uuid4())
SUBNET = str(uuid.uuid4())
CONTRACT = Path(__file__).parent / "contracts" / "load-balancer-v2.yaml"


@pytest.fixture(scope="module")
def spec():
    return yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))


def pointer(*parts: str) -> str:
    return "#/" + "/".join(p.replace("~", "~0").replace("/", "~1") for p in parts)


def check(spec: dict, path: str, method: str, body=None, status: int | None = None):
    """The request body (status None) or the answer of an operation of the contract"""
    if status is None:
        ref = pointer("paths", path, method, "requestBody", "content", "application/json", "schema")
    else:
        ref = pointer("paths", path, method, "responses", str(status), "content", "application/json", "schema")
    # the contract is the root document: its #/components/... references resolve in it
    jsonschema.Draft202012Validator({**spec, "$ref": ref}).validate(body)


class FakeProvider:
    """Keystone, Octavia members and ports of one pool, recording the requests"""

    def __init__(self, spec, catalog=("load-balancer", "network"), expire_first: bool = False):
        self.spec = spec
        self.catalog = catalog
        self.expire_first = expire_first   # the first token is refused once (401)
        self.tokens: list[str] = []
        self.members: dict[str, dict] = {}
        self.requests: list[tuple[str, str]] = []
        self.auth_bodies: list[dict] = []

    def install(self, mock: aioresponses):
        mock.post(f"{KEYSTONE}/tokens", callback=self.token, repeat=True)
        members = re.compile(rf"^{re.escape(OCTAVIA)}v2/lbaas/pools/([^/?]+)/members(\?.*)?$")
        member = re.compile(rf"^{re.escape(OCTAVIA)}v2/lbaas/pools/([^/?]+)/members/([^/?]+)$")
        mock.get(members, callback=self.list_members, repeat=True)
        mock.post(members, callback=self.create_member, repeat=True)
        mock.put(member, callback=self.update_member, repeat=True)
        mock.delete(member, callback=self.delete_member, repeat=True)
        mock.get(re.compile(rf"^{re.escape(OCTAVIA)}v2/lbaas/pools/([^/?]+)$"), callback=self.get_pool, repeat=True)
        mock.get(re.compile(rf"^{re.escape(NETWORK)}v2.0/ports(\?.*)?$"), callback=self.ports, repeat=True)

    def token(self, url, json=None, **kwargs):
        self.auth_bodies.append(json)
        token = f"token-{len(self.tokens) + 1}"
        self.tokens.append(token)
        endpoints = {"load-balancer": OCTAVIA, "network": NETWORK}
        catalog = [{"type": t, "name": t, "endpoints": [{"publicURL": endpoints[t], "region": "RegionOne"}]}
                   for t in self.catalog]
        catalog.append({"type": "identity", "name": "keystone", "endpoints": [{"publicURL": KEYSTONE}]})
        return CallbackResult(status=200, payload={"access": {
            "token": {"id": token, "expires": "2099-01-01T00:00:00Z"}, "serviceCatalog": catalog}})

    def _auth(self, kwargs) -> CallbackResult | None:
        token = (kwargs.get("headers") or {}).get("X-Auth-Token")
        if token not in self.tokens or (self.expire_first and token == "token-1"):
            return CallbackResult(status=401, payload={"error": {"message": "The token is not valid", "code": 401}})
        return None

    def get_pool(self, url, **kwargs):
        self.requests.append(("GET", url.path))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        pool_id = url.path.rsplit("/", 1)[1]
        if pool_id != POOL:
            return CallbackResult(status=404, payload={"faultstring": f"Pool {pool_id} could not be found"})
        return CallbackResult(status=200, payload={"pool": {"id": POOL, "loadbalancers": [{"id": "lb-1"}]}})

    def list_members(self, url, **kwargs):
        self.requests.append(("GET", str(url.relative())))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        wanted = set((url.query.get("tags") or "").split(",")) - {""}
        found = [m for m in self.members.values() if wanted <= set(m["tags"])]
        return CallbackResult(status=200, payload={"members": found})

    def create_member(self, url, json=None, **kwargs):
        self.requests.append(("POST", url.path))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        check(self.spec, "/lbaas/pools/{pool_id}/members", "post", json)
        body = json["member"]
        member = {
            "id": str(uuid.uuid4()), "name": body.get("name", ""), "admin_state_up": body.get("admin_state_up", True),
            "address": body["address"], "protocol_port": body["protocol_port"], "subnet_id": body.get("subnet_id"),
            "tags": body.get("tags", []), "operating_status": "NO_MONITOR", "provisioning_status": "ACTIVE",
            "weight": 1,
        }
        self.members[member["id"]] = member
        return CallbackResult(status=201, payload={"member": member})

    def update_member(self, url, json=None, **kwargs):
        self.requests.append(("PUT", url.path))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        check(self.spec, "/lbaas/pools/{pool_id}/members/{member_id}", "put", json)
        member = self.members.get(url.path.rsplit("/", 1)[1])
        if member is None:
            return CallbackResult(status=404, payload={"faultstring": "Member not found"})
        member.update(json["member"])
        return CallbackResult(status=200, payload={"member": member})

    def delete_member(self, url, **kwargs):
        self.requests.append(("DELETE", url.path))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        if self.members.pop(url.path.rsplit("/", 1)[1], None) is None:
            return CallbackResult(status=404, payload={"faultstring": "Member not found"})
        return CallbackResult(status=204, body="")

    def ports(self, url, **kwargs):
        self.requests.append(("GET", str(url.relative())))
        if (refused := self._auth(kwargs)) is not None:
            return refused
        device = url.query.get("device_id")
        return CallbackResult(status=200, payload={"ports": [{
            "id": "port-1", "device_id": device, "fixed_ips": [{"subnet_id": SUBNET, "ip_address": "10.0.1.5"}]}]})


def client() -> ProviderClient:
    return ProviderClient(KEYSTONE, "autoscaling@internal", "secret", None, timeout=5)


def run(provider: FakeProvider, scenario):
    async def wrapped():
        with aioresponses() as mock:
            provider.install(mock)
            c = client()
            try:
                return await scenario(c)
            finally:
                await c.close()

    return asyncio.run(wrapped())


def test_members_are_created_drained_listed_and_deleted_as_the_contract_says(spec):
    provider = FakeProvider(spec)
    tags = [TAG, group_tag("g-1"), instance_tag("vm-1")]

    async def scenario(c):
        ports = await c.ports_of_device("nic-1")
        address = ports[0]["fixed_ips"][0]["ip_address"]
        member = await c.create_member(POOL, address=address, protocol_port=8080, subnet_id=SUBNET, name="web-1",
                                       tags=tags)
        await c.create_member(POOL, address="10.0.1.9", protocol_port=8080, subnet_id=None, name="other",
                              tags=["someone-else"])
        listed = await c.list_members(POOL, [TAG, group_tag("g-1")])
        drained = await c.update_member(POOL, member["id"], admin_state_up=False)
        deleted = await c.delete_member(POOL, member["id"])
        again = await c.delete_member(POOL, member["id"])
        return member, listed, drained, deleted, again

    member, listed, drained, deleted, again = run(provider, scenario)
    assert member["address"] == "10.0.1.5" and member["tags"] == tags
    assert [m["id"] for m in listed] == [member["id"]]  # only the members with the tags of the group
    assert drained["admin_state_up"] is False
    assert (deleted, again) == (True, False)        # 404: gone already
    # one token, by password, for all requests
    assert provider.auth_bodies == [{"auth": {"passwordCredentials": {"username": "autoscaling@internal",
                                                                       "password": "secret"}}}]
    assert ("GET", "/v2.0/ports?device_id=nic-1") in provider.requests
    assert any(r.startswith("/v2/lbaas/pools/") and "tags=ovirt-autoscaling" in r for _, r in provider.requests)


def test_a_refused_token_is_renewed_once(spec):
    provider = FakeProvider(spec, expire_first=True)

    async def scenario(c):
        return await c.get_pool(POOL)

    assert run(provider, scenario)["id"] == POOL
    assert provider.tokens == ["token-1", "token-2"]


def test_errors_of_the_provider(spec):
    provider = FakeProvider(spec)

    async def scenario(c):
        with pytest.raises(ProviderError) as missing:
            await c.get_pool(str(uuid.uuid4()))
        return missing.value

    error = run(provider, scenario)
    assert error.not_found and "could not be found" in str(error)

    without_octavia = FakeProvider(spec, catalog=("network",))

    async def no_endpoint(c):
        with pytest.raises(ProviderError, match="no load-balancer endpoint"):
            await c.get_pool(POOL)

    run(without_octavia, no_endpoint)

    async def unconfigured():
        with pytest.raises(ProviderError, match="not configured"):
            await ProviderClient(None, None, None, None).get_pool(POOL)

    asyncio.run(unconfigured())


def test_the_fake_answers_like_the_contract(spec):
    """The fake of the controller tests and this one answer members the contract describes"""
    from tests.conftest import FakeProvider as ControllerFake

    async def scenario():
        fake = ControllerFake()
        pool = fake.add_pool()
        member = await fake.create_member(pool, address="10.0.1.5", protocol_port=80, subnet_id=None, name="web",
                                          tags=[TAG])
        return {"member": member}, {"members": await fake.list_members(pool, [TAG])}

    created, listed = asyncio.run(scenario())
    check(spec, "/lbaas/pools/{pool_id}/members", "post", created, status=201)
    check(spec, "/lbaas/pools/{pool_id}/members", "get", listed, status=200)
