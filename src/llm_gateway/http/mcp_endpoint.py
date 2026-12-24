"""The /mcp endpoint: one MCP server (Streamable HTTP) in front of every upstream server.

Stateless: each request is self-contained, so any replica can serve any request. A small
ASGI layer authenticates the bearer key before the MCP SDK sees the request, and leaves the
tenant in the request state for the tool handlers.

Another one watches for the client hanging up. The SDK runs tool handlers in its own task
group, so a client that disconnects never cancels its handler. A call held for approval
would then go on waiting, and run once approved, with nobody there for the result. The
handler learns that its client has left from a ClientPresence, through a context
variable: tasks inherit the context of the request that started them. A client that cancels
and stays connected is the other half: see mcp_cancel.py.

A tenant's tools/list and tools/call requests share one rate limit, checked before anything
else is done for them. A refused call is a tool result, which the model reads and can act
on. A refused listing is a JSON-RPC error: an empty list would say there are no tools.
"""

import math
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from typing import Any

import anyio
from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.shared.exceptions import MCPError
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from llm_gateway.approvals.hold import STAYS_WAITING, Waiter
from llm_gateway.http.admission import Admission, AtCapacityError, LoopLag
from llm_gateway.http.auth import bearer_key
from llm_gateway.http.mcp_cancel import CancelNotices, ClientSessions, cancel_ref
from llm_gateway.http.presenter import error_payload
from llm_gateway.limits.ports import RateLimitedError, RateLimiter
from llm_gateway.tenancy.auth import Authenticator, InvalidApiKeyError
from llm_gateway.tenancy.keys import hash_key
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tenancy.ports import TenantStoreUnavailableError
from llm_gateway.tools.definition_check import PINS_UNAVAILABLE
from llm_gateway.tools.gateway import ToolGateway
from llm_gateway.tools.model import ToolResult
from llm_gateway.tools.pinning import PinsUnavailableError

# Ours, from the range the MCP spec leaves to implementations (-32000 to -32019).
RATE_LIMITED = -32010
DEFINITIONS_UNAVAILABLE = -32011


def build_mcp_server(
    tools: ToolGateway, limiter: RateLimiter, admission: Admission | None = None
) -> Server[Any]:
    admission = admission or Admission(LoopLag())

    async def list_tools(
        ctx: Any, params: types.PaginatedRequestParams | None
    ) -> types.ListToolsResult:
        refused = await _rate_limit_refusal(ctx, limiter)
        if refused is not None:
            if _is_lookup_for_a_call(ctx):
                return types.ListToolsResult(tools=[])  # the call itself gives the refusal
            raise MCPError(
                RATE_LIMITED, _retry_message(refused), {"retry_after_s": _whole_seconds(refused)}
            )
        try:
            specs = await tools.list_tools(_tenant_of(ctx))
        except PinsUnavailableError:
            if _is_lookup_for_a_call(ctx):
                return types.ListToolsResult(tools=[])
            raise MCPError(DEFINITIONS_UNAVAILABLE, PINS_UNAVAILABLE) from None
        return types.ListToolsResult(
            tools=[
                types.Tool(
                    name=spec.qualified_name,
                    description=spec.description,
                    input_schema=dict(spec.input_schema),
                )
                for spec in specs
            ]
        )

    async def call_tool(ctx: Any, params: types.CallToolRequestParams) -> types.CallToolResult:
        tenant = _tenant_of(ctx)
        # Before admission: a flood of refused calls must not hold places others need.
        refused = await _rate_limit_refusal(ctx, limiter)
        if refused is not None:
            return _to_mcp(ToolResult.error(_retry_message(refused)))
        try:
            ticket = admission.admit()  # after auth: a client without a key holds nothing
        except AtCapacityError:
            return _to_mcp(ToolResult.error("The gateway is at capacity. Retry shortly."))
        try:
            client = _Caller(
                _client.get(),
                cancel_ref(ctx.request.headers, ctx.request_id),
                ctx.request.state.key_still_valid,
            )
            result = await tools.call(tenant, params.name, params.arguments or {}, client)
        finally:
            ticket.release()
        return _to_mcp(result)

    return Server("llm-gateway", on_list_tools=list_tools, on_call_tool=call_tool)


def build_mcp_app(
    server: Server[Any],
    authenticator: Authenticator,
    cancels: CancelNotices | None = None,  # None: no call is ever held
) -> tuple[ASGIApp, StreamableHTTPSessionManager]:
    """The ASGI app to mount at /mcp, and the session manager whose run() the host's
    lifespan must enter (mounted apps don't get their own lifespan)."""
    manager = StreamableHTTPSessionManager(app=server, stateless=True, json_response=True)
    app: ASGIApp = _WatchDisconnect(manager.handle_request)
    if cancels is not None:
        app = ClientSessions(app, cancels)
    return _BearerAuth(app, authenticator), manager


class ClientPresence:
    """Whether the client of the current /mcp request is still connected."""

    cancel_ref = None

    def __init__(self) -> None:
        self._left = anyio.Event()

    def has_left(self) -> bool:
        return self._left.is_set()

    def leave(self) -> None:
        self._left.set()

    async def wait_until_left(self) -> None:
        await self._left.wait()


@dataclass(frozen=True)
class _Caller:
    """The client of one tools/call: it can hang up, cancel by ref, or lose its key."""

    connection: Waiter
    cancel_ref: str | None
    key_still_valid: Callable[[], Awaitable[bool]]

    def has_left(self) -> bool:
        return self.connection.has_left()


_client: ContextVar[Waiter] = ContextVar("mcp_client", default=STAYS_WAITING)


class _WatchDisconnect:
    """Once the request body has been read, the only message left for the app is
    http.disconnect. This layer reads it itself, marks the ClientPresence, and hands the
    app a receive() that reports the disconnect too."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        presence = ClientPresence()
        body_read = anyio.Event()

        async def app_receive() -> Message:
            if body_read.is_set():
                await presence.wait_until_left()
                return {"type": "http.disconnect"}
            message = await receive()
            if message["type"] == "http.disconnect":
                presence.leave()
            if message["type"] == "http.disconnect" or not message.get("more_body", False):
                body_read.set()
            return message

        async def watch() -> None:
            await body_read.wait()
            if not presence.has_left() and (await receive())["type"] == "http.disconnect":
                presence.leave()

        token = _client.set(presence)
        try:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(watch)
                await self._app(scope, app_receive, send)
                tasks.cancel_scope.cancel()  # answered: the client's leaving no longer matters
        finally:
            _client.reset(token)


class _BearerAuth:
    def __init__(self, app: ASGIApp, authenticator: Authenticator) -> None:
        self._app = app
        self._authenticator = authenticator

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        try:
            key = bearer_key(Headers(scope=scope).get("authorization"))
            tenant = await self._authenticator.authenticate(key)
        except InvalidApiKeyError:
            response = JSONResponse(
                error_payload("Invalid API key.", "invalid_request_error", "invalid_api_key"),
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)
            return
        except TenantStoreUnavailableError:
            response = JSONResponse(
                error_payload("Authentication is temporarily unavailable.", "service_unavailable"),
                status_code=503,
            )
            await response(scope, receive, send)
            return
        state = scope.setdefault("state", {})
        state["tenant"] = tenant
        # For a call that is held. It keeps the key's hash, which can't be used as a key.
        state["key_still_valid"] = partial(self._authenticator.still_valid, hash_key(key), tenant)
        await self._app(scope, receive, send)


def _tenant_of(ctx: Any) -> Tenant:
    tenant = getattr(getattr(ctx.request, "state", None), "tenant", None)
    if not isinstance(tenant, Tenant):  # only reachable if the auth layer was bypassed
        raise PermissionError("unauthenticated MCP request")
    return tenant


async def _rate_limit_refusal(ctx: Any, limiter: RateLimiter) -> RateLimitedError | None:
    """Takes one slot per HTTP request, not per handler: for a 2026-07-28 tools/call the SDK
    first runs our tools/list handler, and both must get the same answer."""
    state = ctx.request.state
    if not hasattr(state, "rate_limit_refusal"):
        tenant = _tenant_of(ctx)
        state.rate_limit_refusal = None
        try:
            await limiter.acquire(tenant.id)
        except RateLimitedError as error:
            state.rate_limit_refusal = error
    refusal: RateLimitedError | None = state.rate_limit_refusal
    return refusal


def _is_lookup_for_a_call(ctx: Any) -> bool:
    """Whether the SDK is listing tools to check a tools/call. It logs a traceback if that
    listing fails, so a flood of refused calls would flood the log. The SDK has already
    checked this header against the body."""
    return bool(ctx.request.headers.get("mcp-method") == "tools/call")


def _whole_seconds(refused: RateLimitedError) -> int:
    return math.ceil(refused.retry_after_s)


def _retry_message(refused: RateLimitedError) -> str:
    seconds = _whole_seconds(refused)
    return f"Rate limit reached. Retry in {seconds} second{'' if seconds == 1 else 's'}."


def _to_mcp(result: ToolResult) -> types.CallToolResult:
    body: Mapping[str, Any] = {
        "content": list(result.content),
        "is_error": result.is_error,
        "structured_content": result.structured_content,
    }
    return types.CallToolResult.model_validate(body)
