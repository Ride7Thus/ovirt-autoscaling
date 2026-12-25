"""
Who may use the API: [AUTH] auth-plugin.

- role: users that have the role admin-role-id (SuperUser by default), on the System object
  (admin-role-scope = system) or on any object, also through a group (any);
- group: members of the group whose attribute admin-group-attribute-name has the value
  admin-group-attribute-value;
- username: the user admin-user-name only (<login>@<authn profile>, e.g. admin@internal).

Each one asks the SSO token-info first, with the SSO client of the service. A token of another
SSO client, like the session token of WebAdmin the UI plugin passes on, is refused there
(unauthorized_client): then the engine REST API is asked as that user.

Ported from ovirt-provider-ovn provider/auth/plugins/ovirt/authorization_by_*.py
(Copyright 2017-2021 Red Hat, Inc., GPLv2 or later).
"""
import binascii
import logging

from ovirt_autoscaling.auth import Unauthorized, UnauthorizedClient
from ovirt_autoscaling.auth.engine import (
    EngineClient,
    authz_name_of,
    groups_of,
    is_active,
    principal_id_of,
    user_id_of,
)

logger = logging.getLogger(__name__)

ROLE_SCOPE_SYSTEM = "system"
ROLE_SCOPE_ANY = "any"


def _encode(value: str) -> str:
    """DirectoryEntryIdUtils.encode() of the engine"""
    return binascii.b2a_hex(value.encode("utf-8")).decode("ascii").upper()


class Plugin:
    name = ""

    def __init__(self, engine: EngineClient):
        self.engine = engine

    async def validate_token(self, token: str) -> bool:
        """True: the token's user may use the API; raises Unauthorized for a bad token"""
        raise NotImplementedError

    async def _token_info(self, token: str) -> dict | None:
        """token-info, None for a token of another SSO client (ask the REST API then)"""
        try:
            info = await self.engine.token_info(token)
        except UnauthorizedClient:
            return None
        if not is_active(info):
            raise Unauthorized("Token is not active.")
        return info


class AuthorizationByUserName(Plugin):
    name = "username"

    def __init__(self, engine: EngineClient, user_name: str):
        super().__init__(engine)
        self.user_name = user_name

    async def validate_token(self, token: str) -> bool:
        info = await self._token_info(token)
        if info is not None:
            return info.get("user_id") == self.user_name
        return await self._by_api(token)

    async def _by_api(self, token: str) -> bool:
        """The engine REST API names the user <login>@<authz>, the setting is <login>@<authn profile>"""
        user_id = await self.engine.authenticated_user_id(token)
        user = await self.engine.api_get(f"/users/{user_id}", token, unwrap=False)
        login, _, authn_name = self.user_name.rpartition("@")
        try:
            authz_name = authz_name_of(await self.engine.profiles(token), authn_name)
        except KeyError:
            return False
        return user.get("user_name") == f"{login}@{authz_name}"


class AuthorizationByRole(Plugin):
    name = "role"

    def __init__(self, engine: EngineClient, role_id: str, scope: str = ROLE_SCOPE_SYSTEM):
        super().__init__(engine)
        self.role_id = role_id
        if scope not in (ROLE_SCOPE_SYSTEM, ROLE_SCOPE_ANY):
            logger.warning(f"[auth] Unknown admin-role-scope '{scope}', using '{ROLE_SCOPE_SYSTEM}'")
            scope = ROLE_SCOPE_SYSTEM
        self.any_scope = scope == ROLE_SCOPE_ANY

    def _role_ids(self, assigned: list) -> set:
        """Roles of the user (on System), or with any_scope its permissions (on any object, also via groups)"""
        if self.any_scope:
            return {(permission.get("role") or {}).get("id") for permission in assigned}
        return {role.get("id") for role in assigned}

    async def validate_token(self, token: str) -> bool:
        info = await self._token_info(token)
        if info is None:
            return await self._by_api(token)

        user_name, authn_name = user_id_of(info)
        authz_name = authz_name_of(await self.engine.profiles(token), authn_name)
        principal_id = _encode(principal_id_of(info))
        users = await self.engine.api_list("/users", token, {"search": f"usrname={user_name}@{authz_name}"})
        for user in users:
            if user.get("domain_entry_id") == principal_id:
                assigned = await self.engine.follow_link(user, "permissions" if self.any_scope else "roles", token)
                if self.role_id in self._role_ids(assigned):
                    return True
        return False

    async def _by_api(self, token: str) -> bool:
        user_id = await self.engine.authenticated_user_id(token)
        kind = "permissions" if self.any_scope else "roles"
        return self.role_id in self._role_ids(await self.engine.api_list(f"/users/{user_id}/{kind}", token))


# Authz group record keys (the configured attribute name is the ExtMap key, "<name>;<type>;<uuid>")
# and the attribute of a REST group that holds the same value; the REST API encodes the directory id
_REST_GROUP_ATTRIBUTES = {
    "AAA_AUTHZ_GROUP_NAME": ("name", False),
    "AAA_AUTHZ_GROUP_NAMESPACE": ("namespace", False),
    "AAA_AUTHZ_GROUP_ID": ("id", True),
}


class AuthorizationByGroup(Plugin):
    name = "group"

    def __init__(self, engine: EngineClient, attribute_name: str, attribute_value: str):
        super().__init__(engine)
        self.attribute_name = attribute_name
        self.attribute_value = attribute_value

    async def validate_token(self, token: str) -> bool:
        info = await self._token_info(token)
        if info is None:
            return await self._by_api(token)
        return any(group.get(self.attribute_name) == self.attribute_value for group in groups_of(info))

    async def _by_api(self, token: str) -> bool:
        rest = _REST_GROUP_ATTRIBUTES.get(self.attribute_name.split(";", 1)[0])
        if rest is None:
            logger.warning(f"[auth] Group attribute {self.attribute_name} can not be checked through the engine REST API")
            return False
        rest_name, encode = rest
        user_id = await self.engine.authenticated_user_id(token)
        groups = await self.engine.api_list(f"/users/{user_id}/groups", token)
        expected = _encode(self.attribute_value) if encode else self.attribute_value
        return any(group.get(rest_name) == expected for group in groups)
