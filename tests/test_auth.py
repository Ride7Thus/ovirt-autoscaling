"""
Token checks against a fake engine (SSO and REST API through aioresponses), for the three
plugins and for both kinds of tokens: of the service's SSO client (token-info answers) and
of WebAdmin (token-info refuses them: unauthorized_client, the REST API is asked).
"""
import asyncio
import binascii
import re

import aiohttp
import httpx
import pytest
from aioresponses import CallbackResult, aioresponses

from ovirt_autoscaling import config
from ovirt_autoscaling.api import app as main
from ovirt_autoscaling.auth import BadGateway, Forbidden, Unauthorized
from ovirt_autoscaling.auth.authenticator import Authenticator, make_plugin
from ovirt_autoscaling.auth.engine import EngineClient, engine_url_of
from ovirt_autoscaling.auth.plugins import AuthorizationByGroup, AuthorizationByRole, AuthorizationByUserName

ENGINE = "https://engine.test/ovirt-engine"
SUPER_USER = "00000000-0000-0000-0000-000000000001"
DC_ADMIN = "def00002-0000-0000-0000-def000000002"
GROUP_ATTRIBUTE = "AAA_AUTHZ_GROUP_NAME;java.lang.String;0eebe54f-b429-44f3-aa80-4704cbb16835"


def encode(value):
    return binascii.b2a_hex(value.encode()).decode().upper()


# login@authn profile -> what the engine knows of the user
USERS = {
    "admin@internal": {
        "id": "u-admin", "principal": "p-admin", "groups": ["AutoscalingAdmins"],
        "roles": [SUPER_USER], "permissions": [SUPER_USER],
    },
    "bob@internal": {
        "id": "u-bob", "principal": "p-bob", "groups": ["Developers"],
        "roles": [], "permissions": [DC_ADMIN],  # DataCenterAdmin on a data center only
    },
}
# token -> (user, kind): 'sso' tokens are of the service's SSO client, 'web' of WebAdmin
TOKENS = {
    "sso-admin": ("admin@internal", "sso"), "sso-bob": ("bob@internal", "sso"),
    "web-admin": ("admin@internal", "web"), "web-bob": ("bob@internal", "web"),
    "sso-expired": ("admin@internal", "expired"),
}
PASSWORDS = {"admin@internal": "secret", "bob@internal": "bobs"}


def container(java_type, value):
    return [java_type, value]


class FakeEngine:
    def __init__(self):
        self.calls = {"token-info": 0, "api": 0}
        self.down = False

    def install(self, mock: aioresponses):
        mock.post(f"{ENGINE}/sso/oauth/token", callback=self.token, repeat=True)
        mock.post(f"{ENGINE}/sso/oauth/token-info", callback=self.token_info, repeat=True)
        mock.get(re.compile(rf"^{re.escape(ENGINE)}/api.*$"), callback=self.api, repeat=True)

    def token(self, url, data=None, **kwargs):
        user = data["username"]
        if PASSWORDS.get(user) != data["password"]:
            return CallbackResult(status=400, payload={"error": "access_denied", "error_description": "Cannot authenticate"})
        return CallbackResult(payload={"access_token": f"sso-{user.split('@')[0]}", "exp": "1767225600000"})

    def token_info(self, url, data=None, auth=None, **kwargs):
        self.calls["token-info"] += 1
        if self.down:
            raise aiohttp.ClientConnectionError("connection refused")
        if auth is None or (auth.login, auth.password) != ("ovirt-autoscaling", "client-secret"):
            return CallbackResult(status=401, payload={"error": "invalid_client"})
        if data.get("query_type") == "profile-list":
            return CallbackResult(payload={"result": container("java.util.ArrayList", [
                container("java.util.HashMap", {"authn_name": "internal", "authz_name": "internal-authz"}),
            ])})
        user, kind = TOKENS.get(data["token"], (None, None))
        if kind == "web":
            return CallbackResult(status=400, payload={"error": "unauthorized_client", "error_code": "unauthorized_client"})
        if user is None:
            return CallbackResult(status=400, payload={"error": "invalid_grant", "error_description": "Token not found"})
        if kind == "expired":
            return CallbackResult(payload={"active": False})
        entry = USERS[user]
        groups = [container("java.util.HashMap", {GROUP_ATTRIBUTE: name}) for name in entry["groups"]]
        return CallbackResult(payload={"active": True, "user_id": user, "ovirt": container("java.util.HashMap", {
            "principal_id": entry["principal"], "group_ids": container("java.util.ArrayList", groups),
        })})

    def api(self, url, headers=None, params=None, **kwargs):
        self.calls["api"] += 1
        token = headers["Authorization"].removeprefix("Bearer ")
        if token not in TOKENS or TOKENS[token][1] == "expired":
            return CallbackResult(status=401)
        caller = USERS[TOKENS[token][0]]
        path = url.path.removeprefix("/ovirt-engine/api")
        by_id = {entry["id"]: (name, entry) for name, entry in USERS.items()}

        if path == "":
            return CallbackResult(payload={"authenticated_user": {"id": caller["id"]}})
        if path == "/users":
            login = (params or {}).get("search", "").removeprefix("usrname=").split("@")[0]
            found = [entry for name, entry in USERS.items() if name.split("@")[0] == login]
            return CallbackResult(payload={"user": [{
                "id": entry["id"], "domain_entry_id": encode(entry["principal"]),
                "link": [{"rel": rel, "href": f"/ovirt-engine/api/users/{entry['id']}/{rel}"}
                         for rel in ("roles", "permissions")],
            } for entry in found]} if found else {})
        match = re.match(r"^/users/([^/]+)(?:/(\w+))?$", path)
        name, entry = by_id[match.group(1)]
        kind = match.group(2)
        if kind is None:
            return CallbackResult(payload={"id": entry["id"], "user_name": name.replace("@internal", "@internal-authz")})
        if kind == "roles":
            return CallbackResult(payload={"role": [{"id": r} for r in entry["roles"]]} if entry["roles"] else {})
        if kind == "permissions":
            return CallbackResult(payload={"permission": [{"role": {"id": r}} for r in entry["permissions"]]})
        if kind == "groups":
            return CallbackResult(payload={"group": [{"name": g} for g in entry["groups"]]})
        return CallbackResult(status=404)


def engine_client():
    return EngineClient(ENGINE, None, 5, "ovirt-autoscaling", "client-secret")


PLUGINS = {
    "role": lambda: AuthorizationByRole(engine_client(), SUPER_USER),
    "group": lambda: AuthorizationByGroup(engine_client(), GROUP_ATTRIBUTE, "AutoscalingAdmins"),
    "username": lambda: AuthorizationByUserName(engine_client(), "admin@internal"),
}


def call_api(plugin, scenario, engine=None):
    """`scenario(client, engine)` against the API whose tokens `plugin` checks"""
    engine = engine or FakeEngine()
    authenticator = Authenticator(plugin, cache_seconds=60)

    async def run():
        with aioresponses(passthrough=["http://test"]) as mock:
            engine.install(mock)
            transport = httpx.ASGITransport(app=main.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test/v2") as client:
                try:
                    await scenario(client, engine)
                finally:
                    await authenticator.close()

    original = main.authenticator
    main.authenticator = authenticator
    try:
        asyncio.run(run())
    finally:
        main.authenticator = original


def bearer(token):
    return {"Authorization": f"Bearer {token}"}


@pytest.mark.parametrize("kind", ["sso", "web"])
@pytest.mark.parametrize("plugin", list(PLUGINS))
def test_the_admin_is_let_in_and_another_user_is_forbidden(plugin, kind):
    async def scenario(client, engine):
        resp = await client.get("/info", headers=bearer(f"{kind}-admin"))
        assert resp.status_code == 200, resp.text
        resp = await client.get("/info", headers={"X-Auth-Token": f"{kind}-admin"})
        assert resp.status_code == 200

        resp = await client.get("/info", headers=bearer(f"{kind}-bob"))
        assert resp.status_code == 403 and "not allowed" in resp.json()["detail"]

        resp = await client.get("/info")
        assert resp.status_code == 401 and resp.headers["www-authenticate"] == "Bearer"
        for token in ("nonsense", "sso-expired"):
            resp = await client.get("/info", headers=bearer(token))
            assert resp.status_code == 401, (token, resp.text)

    call_api(PLUGINS[plugin](), scenario)


def test_role_on_any_object_counts_only_with_the_any_scope():
    async def scenario_any(client, engine):
        for token in ("sso-bob", "web-bob"):
            assert (await client.get("/info", headers=bearer(token))).status_code == 200

    async def scenario_system(client, engine):
        for token in ("sso-bob", "web-bob"):
            assert (await client.get("/info", headers=bearer(token))).status_code == 403

    call_api(AuthorizationByRole(engine_client(), DC_ADMIN, "any"), scenario_any)
    call_api(AuthorizationByRole(engine_client(), DC_ADMIN, "system"), scenario_system)


def test_successful_checks_are_cached_failures_are_not():
    async def scenario(client, engine):
        for _ in range(3):
            assert (await client.get("/info", headers=bearer("sso-admin"))).status_code == 200
        assert engine.calls["token-info"] == 1

        for _ in range(2):
            assert (await client.get("/info", headers=bearer("sso-bob"))).status_code == 403
        assert engine.calls["token-info"] == 3

    call_api(PLUGINS["username"](), scenario)


def test_unreachable_engine_is_a_bad_gateway():
    engine = FakeEngine()
    engine.down = True

    async def scenario(client, engine):
        resp = await client.get("/info", headers=bearer("sso-admin"))
        assert resp.status_code == 502 and "not reachable" in resp.json()["detail"]

    call_api(PLUGINS["role"](), scenario, engine)


def test_tokens_for_user_name_and_password():
    async def scenario(client, engine):
        resp = await client.post("/tokens", json={"username": "admin@internal", "password": "secret"})
        assert resp.status_code == 201, resp.text
        assert resp.json() == {"token": "sso-admin", "expires_at": "2026-01-01T00:00:00Z"}
        assert (await client.get("/info", headers=bearer(resp.json()["token"]))).status_code == 200

        resp = await client.post("/tokens", json={"username": "admin@internal", "password": "wrong"})
        assert resp.status_code == 401 and "access_denied" in resp.json()["detail"]
        resp = await client.post("/tokens", json={"username": "bob@internal", "password": "bobs"})
        assert resp.status_code == 403

    call_api(PLUGINS["role"](), scenario)


def test_plugin_choice_and_its_settings(monkeypatch):
    monkeypatch.setattr(config, "OVIRT_URL", "https://engine.test/ovirt-engine/api")
    assert isinstance(make_plugin("role"), AuthorizationByRole)
    assert isinstance(make_plugin("USERNAME"), AuthorizationByUserName)
    assert make_plugin("role").engine.engine_url == ENGINE
    with pytest.raises(ValueError, match="not one of role, group, username"):
        make_plugin("static-token")

    monkeypatch.setattr(config, "AUTH_ADMIN_GROUP_ATTRIBUTE_VALUE", None)
    with pytest.raises(ValueError, match="admin-group-attribute-value"):
        make_plugin("group")
    monkeypatch.setattr(config, "AUTH_ADMIN_GROUP_ATTRIBUTE_VALUE", "AutoscalingAdmins")
    assert isinstance(make_plugin("group"), AuthorizationByGroup)

    monkeypatch.setattr(config, "OVIRT_URL", None)
    with pytest.raises(ValueError, match=r"\[OVIRT\] url"):
        make_plugin("role")

    assert engine_url_of("https://e/ovirt-engine/api/") == "https://e/ovirt-engine"


def test_every_v2_path_but_tokens_needs_a_token_in_the_contract():
    """Open: /v2/tokens, and the lifecycle actions by their token (the action token is the permission)"""
    spec = main.app.openapi()
    for path, operations in spec["paths"].items():
        for method, operation in operations.items():
            secured = bool(operation.get("security"))
            public = path == "/v2/tokens" or path.startswith("/v2/lifecycle-actions/{token}/")
            assert secured == (path.startswith("/v2") and not public), (method, path)


def test_every_error_answer_of_the_contract_has_the_error_body():
    spec = main.app.openapi()
    for path, operations in spec["paths"].items():
        for method, operation in operations.items():
            for code, answer in operation["responses"].items():
                if int(code) < 400:
                    continue
                schema = answer.get("content", {}).get("application/json", {}).get("schema")
                assert schema == {"$ref": "#/components/schemas/Error"}, (method, path, code)
            if "{" in path:
                assert "404" in operation["responses"], (method, path)


def test_the_contract_file_is_up_to_date():
    pytest.importorskip("yaml")
    from ovirt_autoscaling.api import openapi

    assert openapi.CONTRACT.read_text(encoding="utf-8") == openapi.render(), (
        "run python -m ovirt_autoscaling.api.openapi"
    )


def test_errors_carry_their_http_status():
    assert (Unauthorized.status, Forbidden.status, BadGateway.status) == (401, 403, 502)
