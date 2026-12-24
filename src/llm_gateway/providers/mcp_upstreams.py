"""UpstreamServers over MCP Streamable HTTP, through the official MCP SDK.

One short-lived client session per operation: simple, nothing to reconnect, and every
operation is bounded by one deadline. (A pooled session per server is a later optimisation.)

Each operation carries a new signed token that tells the server which tenant it is for. The
token and the arguments are meant for the configured URL only, so redirects are refused.

No operation reads past a limit, whatever the server sends, and a large answer waits for room in
memory (limits/answer_room.py). So no server can fill it, and neither can many at once.

A failed call is reported as never sent only when that is certain. Anything else may have run.
"""

import logging
import math
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import anyio
import httpx2
from mcp import ClientSession, MCPError, types
from mcp.client.streamable_http import streamable_http_client
from mcp.shared._httpx_utils import create_mcp_http_client

from llm_gateway.limits.answer_room import AnswerRoom
from llm_gateway.providers.response_limit import Intake, limit_body
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tenancy.upstream_token import UpstreamTokenIssuer
from llm_gateway.tools.model import (
    MAX_TOOLS_PER_SERVER,
    SEPARATOR,
    OutcomeUnknownError,
    ToolLimits,
    ToolResult,
    ToolSpec,
    UnknownToolError,
    UpstreamUnavailableError,
    is_valid_server_name,
)

logger = logging.getLogger(__name__)

_MAX_CAUSE_CHARS = 200  # an MCP error code is the server's to choose
_MAX_WRAPPING_BYTES = 64 * 1024  # what JSON-RPC, MCP and event-stream framing may add to a result


class HttpMcpUpstreams:
    def __init__(
        self,
        servers: Mapping[str, str],
        timeout_s: float,
        tokens: UpstreamTokenIssuer | None = None,  # None: servers aren't told the tenant
        max_result_bytes: int = ToolLimits.max_result_bytes,
        room: AnswerRoom | None = None,
    ) -> None:
        if bad := [name for name in servers if not is_valid_server_name(name)]:
            raise ValueError(
                f"MCP server names must be non-empty, not contain {SEPARATOR!r} "
                f"and not end in '_': {bad}"
            )
        if tokens and (bad := [name for name, url in servers.items() if _has_credentials(url)]):
            raise ValueError(
                "MCP server URLs must not hold a user name or password when upstream tokens are "
                f"on: they would replace the token in the Authorization header: {bad}"
            )
        self._servers = dict(servers)
        self._timeout_s = timeout_s
        self._tokens = tokens
        # Twice, because servers often send a result as content and again as structured content.
        # So a result somewhat over its limit still arrives, and ToolGateway withholds it with
        # its exact size on the audit chain.
        self._max_response_bytes = 2 * max_result_bytes + _MAX_WRAPPING_BYTES
        self._room = room or AnswerRoom()

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        listed: dict[str, _ServersTools] = {}

        async def list_one(name: str) -> None:
            try:
                listed[name] = await self._list_server(tenant, name, math.inf)
            except Exception as error:
                logger.warning("MCP server %s left out of the tool list: %s", name, error)
            # All together get the room of one answer. The largest goes, so a server with a
            # huge list can't push out the others.
            while sum(server.unpacked for server in listed.values()) > self._room.largest:
                largest = max(listed, key=lambda name: listed[name].unpacked)
                del listed[largest]
                logger.warning(
                    "MCP server %s left out of the tool list: all lists together are too large",
                    largest,
                )

        async with anyio.create_task_group() as tasks:
            for name in self._servers:
                tasks.start_soon(list_one, name)
        return [spec for name in self._servers if name in listed for spec in listed[name].specs]

    async def call(
        self,
        tenant: Tenant,
        server: str,
        tool: str,
        arguments: Mapping[str, Any],
        within_s: float = math.inf,
    ) -> ToolResult:
        url = self._url(server)
        answer: ToolResult | None = None
        async with self._room.reading(tenant.id) as reading:
            delivery = _Delivery(Intake(self._max_response_bytes, reading))
            try:
                with anyio.fail_after(min(self._timeout_s, within_s)) as scope:
                    reading.within(scope)
                    async with self._session(tenant, url, delivery) as session:
                        answer = _plain(await _call_tool(session, tool, arguments), delivery)
            except Exception as error:
                cause = f"{server}: {delivery.cause_of(error)}"
                if answer is None:
                    if delivery.may_have_begun:
                        raise OutcomeUnknownError(cause) from error
                    raise UpstreamUnavailableError(cause) from error
                logger.warning("MCP server answered, then its session failed to close: %s", cause)
        return answer

    async def tools_of(
        self, tenant: Tenant, server: str, within_s: float = math.inf
    ) -> list[ToolSpec]:
        return (await self._list_server(tenant, server, within_s)).specs

    async def _list_server(self, tenant: Tenant, server: str, within_s: float) -> "_ServersTools":
        url = self._url(server)
        async with self._room.reading(tenant.id) as reading:
            delivery = _Delivery(Intake(self._max_response_bytes, reading))
            try:
                with anyio.fail_after(min(self._timeout_s, within_s)) as scope:
                    reading.within(scope)
                    async with self._session(tenant, url, delivery) as session:
                        listed = await _list_tools(session)
            except Exception as error:
                raise UpstreamUnavailableError(delivery.cause_of(error)) from error
        if len(listed) > MAX_TOOLS_PER_SERVER:
            logger.warning(
                "MCP server %s offers over %d tools; the rest are left out",
                server, MAX_TOOLS_PER_SERVER,
            )  # fmt: skip
        token = delivery.sent_token
        specs = [_spec(server, tool, token) for tool in listed[:MAX_TOOLS_PER_SERVER]]
        return _ServersTools(specs, reading.unpacked)

    def _url(self, server: str) -> str:
        try:
            return self._servers[server]
        except KeyError:
            raise UnknownToolError(f"no MCP server named {server!r}") from None

    @asynccontextmanager
    async def _session(
        self, tenant: Tenant, url: str, delivery: "_Delivery"
    ) -> AsyncIterator[ClientSession]:
        # Made here and not earlier: a call can wait almost a token's lifetime for approval.
        token = self._tokens.issue(tenant, url) if self._tokens else None
        delivery.sent_token = token
        headers = {"Authorization": f"Bearer {token}"} if token else None
        timeout = httpx2.Timeout(self._timeout_s, connect=min(self._timeout_s, 2.0))
        async with (
            create_mcp_http_client(headers, timeout) as http_client,
            streamable_http_client(
                url, http_client=http_client, max_sse_event_size=self._max_response_bytes
            ) as (read, write),
            ClientSession(read, write, read_timeout_seconds=self._timeout_s) as session,
        ):
            http_client.event_hooks = {
                "request": [delivery.on_request],
                "response": [delivery.on_response],
            }
            await session.initialize()
            yield session


@dataclass(frozen=True)
class _ServersTools:
    specs: list[ToolSpec]
    unpacked: int  # about how much memory they take


def _has_credentials(url: str) -> bool:
    return bool(httpx2.URL(url).userinfo)


async def _list_tools(session: ClientSession) -> list[types.Tool]:
    """Every page, until there are too many tools."""
    page = await session.list_tools()
    tools = page.tools
    while page.next_cursor is not None and len(tools) <= MAX_TOOLS_PER_SERVER:
        params = types.PaginatedRequestParams(cursor=page.next_cursor)
        page = await session.list_tools(params=params)
        tools = tools + page.tools
    return tools


def _spec(server: str, tool: types.Tool, sent_token: str | None) -> ToolSpec:
    annotations = None
    if tool.annotations is not None:
        annotations = tool.annotations.model_dump(mode="json", by_alias=True, exclude_none=True)
    return ToolSpec(server, tool.name, tool.description, tool.input_schema, annotations, sent_token)


async def _call_tool(
    session: ClientSession, tool: str, arguments: Mapping[str, Any]
) -> types.CallToolResult:
    """`session.call_tool` without its check of the result against the server's output schema.

    The server writes both, so the check proves nothing. It runs the server's regexes on our
    event loop, and it sends a second request (`tools/list`) that can fail after the call ran.
    """
    params = types.CallToolRequestParams(name=tool, arguments=dict(arguments))
    return await session.send_request(types.CallToolRequest(params=params), types.CallToolResult)


def _plain(answer: types.CallToolResult, delivery: "_Delivery") -> ToolResult:
    return ToolResult(
        content=tuple(block.model_dump(mode="json", exclude_none=True) for block in answer.content),
        is_error=answer.is_error,
        structured_content=answer.structured_content,
        sent_token=delivery.sent_token,
    )


class RedirectRefusedError(Exception):
    """The server answered with a redirect. The configured URL must be its final address."""


class _Delivery:
    """Watches one session's HTTP traffic: how far its tool call got, and how much comes back."""

    def __init__(self, intake: Intake) -> None:
        self.may_have_begun = False
        self.sent_token: str | None = None
        self._intake = intake
        self._refused_with: int | None = None

    async def on_request(self, request: httpx2.Request) -> None:
        if b"tools/call" in request.content:
            request.extensions["trace"] = self._on_call_progress

    async def on_response(self, response: httpx2.Response) -> None:
        if response.has_redirect_location:
            raise RedirectRefusedError
        limit_body(response, self._intake)
        if response.request.method == "POST" and response.status_code >= 400:
            self._refused_with = response.status_code

    async def _on_call_progress(self, event: str, _: Mapping[str, Any]) -> None:
        # httpcore names each step. Only opening the connection is sure to come before the
        # first byte of the request, so every other step, known or not, counts as sending.
        if not event.startswith("connection."):
            self.may_have_begun = True

    def cause_of(self, error: Exception) -> str:
        """What went wrong, for the audit chain: types and codes only, because the text of an
        error can quote the server, at any length and with secrets in it."""
        causes = list(dict.fromkeys(_name(leaf) for leaf in _leaves(error)))
        if self._refused_with is not None:
            causes.append(f"HTTP {self._refused_with}")
        if self._intake.cut_off:
            causes.append(self._intake.cut_off)
        return ", ".join(causes)[:_MAX_CAUSE_CHARS]


def _leaves(error: BaseException) -> Iterator[BaseException]:
    """The errors that task groups wrapped in (nested) exception groups."""
    if isinstance(error, BaseExceptionGroup):
        for inner in error.exceptions:
            yield from _leaves(inner)
    else:
        yield error


def _name(error: BaseException) -> str:
    if isinstance(error, MCPError):
        return f"MCP error {error.code}"
    return type(error).__name__
