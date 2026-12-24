"""What the gateway asks for before it calls an upstream MCP server: a token that tells
that one server which tenant the call is for.

The client's own API key is never passed on (the MCP spec forbids it): an upstream holding
it could act as that client everywhere the key works.
"""

from dataclasses import dataclass
from typing import Protocol

from llm_gateway.tenancy.model import Tenant

# Long enough for one upstream operation, short enough that a leaked token is soon useless.
TOKEN_LIFETIME_S = 60
# How far the gateway's and an upstream's clocks may disagree.
CLOCK_SKEW_S = 5


class InvalidUpstreamTokenError(Exception):
    """The token can't be trusted. The message says why, and never holds the token."""


@dataclass(frozen=True)
class VerifiedCaller:
    """Who a valid token speaks for.

    To detect replay, an upstream remembers `token_id` until `expires_at` + CLOCK_SKEW_S.
    One MCP operation is several HTTP requests with the same token, so a repeat is only
    suspicious on the tool call itself.
    """

    tenant: Tenant
    token_id: str
    expires_at: int  # Unix seconds


class UpstreamTokenIssuer(Protocol):
    def issue(self, tenant: Tenant, upstream: str) -> str:
        """A new token for this tenant that only `upstream` accepts.

        `upstream` is the identifier that server knows itself by (the token's audience).
        """
        ...
