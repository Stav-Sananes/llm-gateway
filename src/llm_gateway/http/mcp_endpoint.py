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
else is done for them. Then each takes a place, of which a tenant only gets a share
(tenant_shares.py). A refused call is a tool result, which the model reads and can act on. A
refused listing is a JSON-RPC error: an empty list would say there are no tools.
"""

import math
from collections.abc import Awaitable, Callable, Mapping
from contextlib import AbstractContextManager, nullcontext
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

from llm_gateway.approvals.hold import STAYS_WAITING, PatientWaiter, Waiter
from llm_gateway.http.admission import Admission, AtCapacityError, LoopLag
from llm_gateway.http.auth import bearer_key
from llm_gateway.http.mcp_cancel import CancelNotices, ClientSessions, cancel_ref
from llm_gateway.http.presenter import error_payload
from llm_gateway.http.tenant_shares import OverShareError, Place, TenantShares
from llm_gateway.limits.answer_room import AnswerRoom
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
AT_CAPACITY = -32012

# Metadata keys with this prefix are the gateway's: a server's are removed. A result whose own
# `_meta` has the origin "gateway" was written by the gateway alone. It doesn't mean that the
# call never ran: the text says what is known about that.
_OUR_META = "io.github.stav-sananes.llm-gateway/"
ORIGIN_KEY = f"{_OUR_META}origin"


def build_mcp_server(
    tools: ToolGateway,
    limiter: RateLimiter,
    shares: TenantShares | None = None,
    room: AnswerRoom | None = None,
) -> Server[Any]:
    shares = shares or TenantShares(Admission(LoopLag()))
    room = room or AnswerRoom()

    async def list_tools(
        ctx: Any, params: types.PaginatedRequestParams | None
    ) -> types.ListToolsResult:
        try:
            place = await _admitted(ctx, limiter, shares)
        except _RefusedError as refused:
            if _is_lookup_for_a_call(ctx):
                return types.ListToolsResult(tools=[])  # the call itself gives the refusal
            raise MCPError(
                refused.code, str(refused), {"retry_after_s": refused.retry_after_s}
            ) from None
        try:
            tenant = _tenant_of(ctx)
            # For a lookup, the lists are gone before the call that follows it.
            async with room.stay(tenant.id) if _is_lookup_for_a_call(ctx) else nullcontext():
                specs = await tools.list_tools(tenant)
        except PinsUnavailableError:
            if _is_lookup_for_a_call(ctx):
                return types.ListToolsResult(tools=[])
            raise MCPError(DEFINITIONS_UNAVAILABLE, PINS_UNAVAILABLE) from None
        finally:
            place.release()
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
        try:
            place = await _admitted(ctx, limiter, shares)
        except _RefusedError as refused:
            return _to_mcp(ToolResult.error(str(refused)))
        try:
            client = _Caller(
                _client.get(),
                cancel_ref(ctx.request.headers, ctx.request_id),
                ctx.request.state.key_still_valid,
                place,
            )
            result = await tools.call(tenant, params.name, params.arguments or {}, client)
        finally:
            place.release()
        return _to_mcp(result)

    return Server("llm-gateway", on_list_tools=list_tools, on_call_tool=call_tool)


def build_mcp_app(
    server: Server[Any],
    authenticator: Authenticator,
    cancels: CancelNotices | None = None,  # None: no call is ever held
    room: AnswerRoom | None = None,
) -> tuple[ASGIApp, StreamableHTTPSessionManager]:
    """The ASGI app to mount at /mcp, and the session manager whose run() the host's
    lifespan must enter (mounted apps don't get their own lifespan)."""
    manager = StreamableHTTPSessionManager(app=server, stateless=True, json_response=True)
    app: ASGIApp = _WatchDisconnect(manager.handle_request)
    app = _RoomForAnswers(app, room or AnswerRoom())
    if cancels is not None:
        app = ClientSessions(app, cancels)
    return _BearerAuth(app, authenticator), manager


class _RoomForAnswers:
    """Large answers of MCP servers give their room back once the response has been handed over.
    The SDK keeps copies of them until then, long after the tool handler is done."""

    def __init__(self, app: ASGIApp, room: AnswerRoom) -> None:
        self._app = app
        self._room = room

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        async with self._room.stay(scope["state"]["tenant"].id):
            await self._app(scope, receive, send)


class ClientPresence(PatientWaiter):
    """Whether the client of the current /mcp request is still connected."""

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
    place: Place

    def has_left(self) -> bool:
        return self.connection.has_left()

    def parked(self) -> AbstractContextManager[None]:
        return self.place.parked()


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


class _RefusedError(Exception):
    """This request does no work now. The message says when to retry."""

    def __init__(self, code: int, why: str, retry_after_s: int) -> None:
        unit = "second" if retry_after_s == 1 else "seconds"
        super().__init__(f"{why} Retry in {retry_after_s} {unit}.")
        self.code = code
        self.retry_after_s = retry_after_s


async def _admitted(ctx: Any, limiter: RateLimiter, shares: TenantShares) -> Place:
    """A place to do the work in. Raises _RefusedError.

    One rate-limit slot per HTTP request, not per handler: for a 2026-07-28 tools/call the SDK
    first runs our tools/list handler. A refusal is remembered, so both get the same answer."""
    state, tenant = ctx.request.state, _tenant_of(ctx)
    refusal: _RefusedError | None = getattr(state, "refusal", None)
    if refusal is not None:
        raise refusal
    try:
        # Before the place: a flood of refused calls must not hold places others need.
        if not hasattr(state, "has_rate_slot"):
            await limiter.acquire(tenant.id)
            state.has_rate_slot = True
        return shares.admit(tenant.id)
    except RateLimitedError as error:
        wait_s = math.ceil(error.retry_after_s)
        state.refusal = _RefusedError(RATE_LIMITED, "Rate limit reached.", wait_s)
    except OverShareError as error:
        why = "Too many of this tenant's calls are running."
        state.refusal = _RefusedError(AT_CAPACITY, why, error.retry_after_s)
    except AtCapacityError as error:
        why = "The gateway is at capacity."
        state.refusal = _RefusedError(AT_CAPACITY, why, error.retry_after_s)
    raise state.refusal


def _is_lookup_for_a_call(ctx: Any) -> bool:
    """Whether the SDK is listing tools to check a tools/call. It logs a traceback if that
    listing fails, so a flood of refused calls would flood the log. The SDK has already
    checked this header against the body."""
    return bool(ctx.request.headers.get("mcp-method") == "tools/call")


def _to_mcp(result: ToolResult) -> types.CallToolResult:
    body: Mapping[str, Any] = {
        "content": list(result.content),
        "is_error": result.is_error,
        "structured_content": result.structured_content,
    }
    answer = types.CallToolResult.model_validate(body)
    for block in answer.content:
        block.meta = _without_ours(block.meta)
        if isinstance(block, types.EmbeddedResource):
            block.resource.meta = _without_ours(block.resource.meta)
    answer.meta = {ORIGIN_KEY: "gateway"} if result.from_gateway else None
    return answer


def _without_ours(meta: Mapping[str, Any] | None) -> dict[str, Any] | None:
    theirs = {key: value for key, value in (meta or {}).items() if not key.startswith(_OUR_META)}
    return theirs or None
