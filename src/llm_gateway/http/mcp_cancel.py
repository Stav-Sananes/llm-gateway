"""A client that gives up on a held call without hanging up.

On a timeout the MCP SDKs send `notifications/cancelled` in a new request and leave the call's
own connection open, so watching for a disconnect is not enough. The cancel names a JSON-RPC
request id, which each client counts from 0: two agents that share a tenant's key both have a
call 7. So the gateway gives each client a random `Mcp-Session-Id` in the answer to
`initialize`, and clients send it back with every request. It keeps nothing about sessions, and
any replica serves any of them. The session only tells one client's request 7 from another's.

A cancel ends the call with the same tenant, session and request id. Without a session it could
be meant for another client's call, so it ends nothing: then only hanging up does.

The MCP SDK can't do this. In stateless mode it drops the notification.
"""

import hashlib
import json
import math
import uuid
from collections import deque
from typing import Any

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from llm_gateway.approvals.hold import ApprovalHold
from llm_gateway.approvals.ports import ApprovalUnavailableError
from llm_gateway.limits.ports import RateLimitedError, RateLimiter
from llm_gateway.tenancy.model import Tenant

SESSION_HEADER = "mcp-session-id"
_MAX_PARSED_BYTES = 64 * 1024  # an initialize or a cancel is far smaller


def cancel_ref(headers: Headers, request_id: object) -> str | None:
    """Names one call of one client. A digest, because the client chooses both parts and their
    length. None when the call can't be told from another client's."""
    session = headers.get(SESSION_HEADER)
    if not session or not isinstance(request_id, str | int) or isinstance(request_id, bool):
        return None
    return hashlib.sha256(json.dumps([session, request_id]).encode()).hexdigest()


class CancelNotices:
    """Passes a tenant's cancels on to its held calls, within its rate limit."""

    def __init__(self, hold: ApprovalHold, limiter: RateLimiter) -> None:
        self._hold = hold
        self._limiter = limiter

    async def refusal(self, tenant: Tenant, ref: str) -> Response | None:
        """None once the cancel is stored. A refusal is an HTTP error, as a notification has no
        JSON-RPC answer: the client must not believe in a cancel that was lost."""
        try:
            await self._limiter.acquire(tenant.id)
            await self._hold.cancel(tenant.id, ref)
        except RateLimitedError as error:
            return Response(
                status_code=429, headers={"Retry-After": str(math.ceil(error.retry_after_s))}
            )
        except ApprovalUnavailableError:
            return Response(status_code=503)
        return None


class ClientSessions:
    """ASGI layer behind authentication: names each new client, and hears its cancels."""

    def __init__(self, app: ASGIApp, notices: CancelNotices) -> None:
        self._app = app
        self._notices = notices

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        read = await _read_body(receive)
        message = _parsed(read)

        async def replay() -> Message:
            return read.popleft() if read else await receive()

        async def send_with_session(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)[SESSION_HEADER] = uuid.uuid4().hex
            await send(message)

        if message.get("method") == "notifications/cancelled":
            params = message.get("params")
            request_id = params.get("requestId") if isinstance(params, dict) else None
            ref = cancel_ref(Headers(scope=scope), request_id)
            if ref and (refusal := await self._notices.refusal(scope["state"]["tenant"], ref)):
                await refusal(scope, replay, send)
                return
        starts = message.get("method") == "initialize"
        await self._app(scope, replay, send_with_session if starts else send)


async def _read_body(receive: Receive) -> deque[Message]:
    """The request's messages up to the end of its body, or to the client's hanging up."""
    read: deque[Message] = deque()
    while not read or (read[-1]["type"] == "http.request" and read[-1].get("more_body", False)):
        read.append(await receive())
    return read


def _parsed(read: deque[Message]) -> dict[str, Any]:
    """The JSON-RPC message, or nothing if it is too big or broken: the SDK answers those."""
    body = b"".join(message.get("body", b"") for message in read)
    if len(body) > _MAX_PARSED_BYTES:
        return {}
    try:
        message = json.loads(body)
    except (ValueError, RecursionError):
        return {}
    return message if isinstance(message, dict) else {}
