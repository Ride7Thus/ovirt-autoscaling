"""
Authorization of API users by SSO tokens of the oVirt engine.

Ported to asyncio from the auth plugins of ovirt-provider-ovn
(provider/auth/plugins/ovirt: sso.py, api.py, authorization_by_*.py;
Copyright 2017-2021 Red Hat, Inc., GPLv2 or later).
"""


class AuthError(Exception):
    """A token could not be accepted; status is the HTTP status of the API answer"""
    status = 500


class Unauthorized(AuthError):
    status = 401


class UnauthorizedClient(Unauthorized):
    """
    The SSO refused token-info because the token belongs to another client, e.g. a WebAdmin
    session token (client ovirt-engine-core). The token may still be valid: the engine REST
    API accepts it.
    """


class Forbidden(AuthError):
    status = 403


class BadGateway(AuthError):
    status = 502


class GatewayTimeout(AuthError):
    status = 504
