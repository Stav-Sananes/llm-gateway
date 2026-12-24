"""What the MCP aggregator needs from the upstream MCP servers."""

import math
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import ToolResult, ToolSpec


class UpstreamServers(Protocol):
    """`tenant` is who the request is made for. It comes from the caller's API key, never from
    the arguments, and an implementation tells the server who it is."""

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        """Every tool of every reachable server. Unreachable servers are left out."""
        ...

    async def tools_of(
        self, tenant: Tenant, server: str, within_s: float = math.inf
    ) -> Sequence[ToolSpec]:
        """What one server offers now, if it says so in `within_s` and its own time limit.

        Raises UnknownToolError (no such server) or UpstreamUnavailableError."""
        ...

    async def call(
        self,
        tenant: Tenant,
        server: str,
        tool: str,
        arguments: Mapping[str, Any],
        within_s: float = math.inf,
    ) -> ToolResult:
        """The server's answer, if one arrived in `within_s` and the server's own time limit.
        It is as the server sent it, with the token that the server was sent in `sent_token`.

        Raises UnknownToolError (no such server) or UpstreamUnavailableError only when the call
        was certainly not sent, and OutcomeUnknownError whenever it may have run. Their messages
        go on the audit chain: they name the cause and never quote the server.
        """
        ...
