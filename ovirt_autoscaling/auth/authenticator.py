"""The token check of every API request: the plugin of [AUTH] auth-plugin, with a short cache"""
import hashlib
import logging
import time
from datetime import datetime, timezone

from ovirt_autoscaling import config
from ovirt_autoscaling.auth import AuthError, Forbidden
from ovirt_autoscaling.auth.engine import EngineClient, engine_url_of
from ovirt_autoscaling.auth.plugins import AuthorizationByGroup, AuthorizationByRole, AuthorizationByUserName, Plugin

logger = logging.getLogger(__name__)

PLUGINS = ("role", "group", "username")


def make_plugin(name: str | None = None, engine: EngineClient | None = None) -> Plugin:
    name = (name or config.AUTH_PLUGIN or "").lower()
    if name not in PLUGINS:
        raise ValueError(f"[AUTH] auth-plugin: '{name}' is not one of {', '.join(PLUGINS)}")
    if engine is None:
        engine_url = engine_url_of(config.OVIRT_URL)
        if not engine_url:
            raise ValueError("[OVIRT] url is not set: the API checks tokens with the engine SSO")
        engine = EngineClient(engine_url, config.OVIRT_CA_FILE, config.AUTH_TIMEOUT,
                              config.AUTH_SSO_CLIENT_ID, config.AUTH_SSO_CLIENT_SECRET)
        if not config.AUTH_SSO_CLIENT_SECRET:
            logger.error("[auth] [AUTH] sso-client-secret is not set: run `ovirt-autoscaling-setup sso`")
    if name == "role":
        return AuthorizationByRole(engine, config.AUTH_ADMIN_ROLE_ID, config.AUTH_ADMIN_ROLE_SCOPE)
    if name == "group":
        if not config.AUTH_ADMIN_GROUP_ATTRIBUTE_VALUE:
            raise ValueError("[AUTH] admin-group-attribute-value is required with auth-plugin = group")
        return AuthorizationByGroup(engine, config.AUTH_ADMIN_GROUP_ATTRIBUTE_NAME,
                                    config.AUTH_ADMIN_GROUP_ATTRIBUTE_VALUE)
    return AuthorizationByUserName(engine, config.AUTH_ADMIN_USER_NAME)


def make_reader_plugin(engine: EngineClient, role_id: str | None = None) -> Plugin | None:
    """Readers of instance metadata: [AUTH] metadata-reader-role-id; None when it is empty"""
    role_id = config.AUTH_METADATA_READER_ROLE_ID if role_id is None else role_id
    if not role_id:
        return None
    return AuthorizationByRole(engine, role_id, config.AUTH_ADMIN_ROLE_SCOPE)


class Authenticator:
    """
    Successful checks are remembered for cache_seconds, so a GUI or a scaler polling the API
    does not ask the SSO on every request; failed ones never are.

    factory makes the plugin on first use (make_plugin by default); an authenticator that
    shares the engine client of another one (owns_engine false) does not close it.
    """

    def __init__(self, plugin: Plugin | None = None, cache_seconds: int | None = None,
                 factory=None, owns_engine: bool = True, purpose: str = "manage autoscaling"):
        self._plugin = plugin
        self._factory = factory or make_plugin
        self.owns_engine = owns_engine
        self.purpose = purpose
        self.cache_seconds = config.AUTH_TOKEN_CACHE_SECONDS if cache_seconds is None else cache_seconds
        self._valid_until: dict[str, float] = {}

    @property
    def plugin(self) -> Plugin:
        if self._plugin is None:
            self._plugin = self._factory()
        return self._plugin

    def clear(self):
        self._valid_until.clear()

    async def close(self):
        if self._plugin is not None and self.owns_engine:
            await self._plugin.engine.close()

    async def validate(self, token: str) -> None:
        """Raises Unauthorized (bad token), Forbidden (another user), BadGateway / GatewayTimeout"""
        key = hashlib.sha256(token.encode("utf-8")).hexdigest()
        now = time.monotonic()
        if self._valid_until.get(key, 0) > now:
            return
        try:
            allowed = await self.plugin.validate_token(token)
        except AuthError:
            raise
        except (KeyError, IndexError, TypeError, ValueError) as e:
            # an answer of the engine the plugin did not expect
            logger.warning(f"[auth] Unexpected answer of the engine while checking a token: {e!r}")
            raise Forbidden("The engine did not confirm the user's rights") from None
        if not allowed:
            raise Forbidden(f"The user is not allowed to {self.purpose} (auth-plugin {self.plugin.name})")
        if self.cache_seconds > 0:
            for stale in [k for k, until in self._valid_until.items() if until <= now]:
                del self._valid_until[stale]
            self._valid_until[key] = now + self.cache_seconds

    async def create_token(self, username: str, password: str) -> dict:
        """An SSO token of the user, checked like any request: {token, expires_at}"""
        answer = await self.plugin.engine.create_token(username, password)
        token = answer.get("access_token")
        if not token:
            raise Forbidden("The engine SSO returned no token")
        await self.validate(token)
        return {"token": token, "expires_at": _expiry(answer.get("exp"))}


def _expiry(exp) -> datetime | None:
    """The SSO gives the end of the session in milliseconds since the epoch, as a string"""
    try:
        return datetime.fromtimestamp(int(exp) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError):
        return None
