"""
The engine SSO (/sso/oauth) and REST API (/api) calls the authorization plugins need.

Ported from ovirt-provider-ovn provider/auth/plugins/ovirt/{sso,api}.py
(Copyright 2017-2021 Red Hat, Inc., GPLv2 or later).
"""
import asyncio
import logging
import ssl

import aiohttp

from ovirt_autoscaling.auth import BadGateway, Forbidden, GatewayTimeout, Unauthorized, UnauthorizedClient

logger = logging.getLogger(__name__)

SSO_TOKEN_PATH = "/sso/oauth/token"
SSO_TOKEN_INFO_PATH = "/sso/oauth/token-info"
API_PATH = "/api"
SSO_HEADERS = {"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"}
API_HEADERS = {"Accept": "application/json", "Content-Type": "application/json"}
TOKEN_SCOPE = "ovirt-app-api ovirt-ext=token-info:validate"
PUBLIC_AUTHZ_SEARCH_SCOPE = "ovirt-ext=token-info:public-authz-search"
ERR_UNAUTHORIZED_CLIENT = "unauthorized_client"


def engine_url_of(api_url: str | None) -> str | None:
    """https://engine/ovirt-engine from the API URL https://engine/ovirt-engine/api"""
    if not api_url:
        return None
    url = api_url.rstrip("/")
    return url[: -len(API_PATH)] if url.endswith(API_PATH) else url


class EngineClient:
    def __init__(self, engine_url: str, ca_file: str | None, timeout: float,
                 client_id: str | None, client_secret: str | None):
        self.engine_url = engine_url.rstrip("/")
        self.ca_file = ca_file
        self.timeout = timeout
        self.client_id = client_id
        self.client_secret = client_secret
        self._session: aiohttp.ClientSession | None = None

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
    # SSO
    # ------------------------------------------------------------------

    def _client_auth(self) -> aiohttp.BasicAuth:
        return aiohttp.BasicAuth(self.client_id or "", self.client_secret or "")

    async def _sso_post(self, path: str, data: dict, client_auth: bool = False) -> dict:
        url = self.engine_url + path
        logger.debug(f"[auth] Connecting to the engine SSO: {url}")
        try:
            async with self._get_session().post(
                url, data=data, headers=SSO_HEADERS, auth=self._client_auth() if client_auth else None
            ) as response:
                try:
                    result = await response.json(content_type=None)
                except ValueError:
                    result = None
                if response.status >= 400 or (isinstance(result, dict) and "error" in result):
                    _raise_sso_error(response.status, result)
                if not isinstance(result, dict):
                    raise BadGateway(f"The engine SSO answered HTTP {response.status} without JSON")
                return result
        except asyncio.TimeoutError as e:
            raise GatewayTimeout(f"The engine SSO did not answer: {e}") from None
        except aiohttp.ClientError as e:
            raise BadGateway(f"The engine SSO is not reachable: {e}") from None

    async def create_token(self, username: str, password: str) -> dict:
        """The SSO answer of a password grant: access_token, exp, ..."""
        return await self._sso_post(SSO_TOKEN_PATH, {
            "grant_type": "password",
            "scope": TOKEN_SCOPE,
            "username": username,
            "password": password,
        })

    async def token_info(self, token: str) -> dict:
        return await self._sso_post(SSO_TOKEN_INFO_PATH, {"token": token}, client_auth=True)

    async def profiles(self, token: str) -> list[dict]:
        """The authn/authz profiles of the engine (the first element of a container is its Java type)"""
        result = await self._sso_post(SSO_TOKEN_INFO_PATH, {
            "token": token,
            "query_type": "profile-list",
            "scope": PUBLIC_AUTHZ_SEARCH_SCOPE,
        }, client_auth=True)
        return [entry[1] for entry in result["result"][1]]

    # ------------------------------------------------------------------
    # REST API
    # ------------------------------------------------------------------

    async def api_get(self, path_or_url: str, token: str, params: dict | None = None, unwrap: bool = True):
        """
        The JSON of a GET. With unwrap, a collection ({"user": [...]}) comes as the list.
        """
        url = path_or_url if path_or_url.startswith("http") else f"{self.engine_url}{API_PATH}{path_or_url}"
        headers = {**API_HEADERS, "Authorization": f"Bearer {token}"}
        try:
            async with self._get_session().get(url, headers=headers, params=params) as response:
                if response.status == 401:
                    raise Unauthorized("The engine refused the token")
                if response.status >= 400:
                    try:
                        content = await response.json(content_type=None)
                        message = f"{content['reason']}: {content['detail']}"
                    except (ValueError, KeyError, TypeError):
                        message = f"{response.status} {response.reason}"
                    if response.status >= 500:
                        raise BadGateway(message)
                    raise Forbidden(message)
                data = await response.json(content_type=None)
        except asyncio.TimeoutError as e:
            raise GatewayTimeout(f"The engine API did not answer: {e}") from None
        except aiohttp.ClientError as e:
            raise BadGateway(f"The engine API is not reachable: {e}") from None
        if unwrap and isinstance(data, dict) and len(data) == 1:
            return next(iter(data.values()))
        return data

    async def api_list(self, path: str, token: str, params: dict | None = None) -> list:
        # An empty collection comes as {}, a non-empty one is unwrapped to a list
        collection = await self.api_get(path, token, params)
        return collection if isinstance(collection, list) else []

    async def authenticated_user_id(self, token: str) -> str:
        """
        The id of the engine user the token belongs to. The engine accepts the tokens of all
        SSO clients here, also those token-info refuses.
        """
        api = await self.api_get("", token, unwrap=False)
        user = api.get("authenticated_user") if isinstance(api, dict) else None
        if not user or not user.get("id"):
            raise Unauthorized("The engine did not identify the token's user")
        return user["id"]

    async def follow_link(self, obj: dict, rel: str, token: str):
        link = next((link for link in obj.get("link", []) if link.get("rel") == rel), None)
        if link is None:
            return []
        host = self.engine_url.split("/", 3)
        base = "/".join(host[:3])  # https://engine
        result = await self.api_get(base + link["href"], token)
        return result if isinstance(result, list) else []


def _raise_sso_error(status: int, result) -> None:
    if isinstance(result, dict) and "error" in result:
        details = f"{result.get('error_code', '')}{result.get('error_description', '')}"
        message = f"Error during SSO authentication {result['error']} : {details}"
        # The engine puts the error code into error_code for requests with the REST API scope,
        # into error otherwise
        if ERR_UNAUTHORIZED_CLIENT in (result.get("error_code"), result["error"]):
            raise UnauthorizedClient(message)
        raise Unauthorized(message)
    if status >= 500:
        raise BadGateway(f"The engine SSO answered HTTP {status}")
    raise Unauthorized(f"The engine SSO answered HTTP {status}")


# token-info answers

def is_active(token_info: dict) -> bool:
    return bool(token_info.get("active"))


def user_id_of(token_info: dict) -> tuple[str, str]:
    """('admin', 'internal') of user_id 'admin@internal' (login, authn profile)"""
    user, _, profile = token_info["user_id"].rpartition("@")
    return user, profile


def principal_id_of(token_info: dict) -> str:
    return token_info["ovirt"][1]["principal_id"]


def groups_of(token_info: dict) -> list[dict]:
    return [container[1] for container in token_info["ovirt"][1]["group_ids"][1]]


def authz_name_of(profiles: list[dict], authn_name: str) -> str:
    for profile in profiles:
        if profile.get("authn_name") == authn_name:
            return profile["authz_name"]
    raise KeyError(authn_name)
