"""An upstream MCP server that wants to know which tenant is calling."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import anyio
from starlette.datastructures import Headers
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenIssuer, JwtUpstreamTokenVerifier
from llm_gateway.tenancy.upstream_token import InvalidUpstreamTokenError, VerifiedCaller
from tests.support.servers import serving
from tests.unit.test_upstream_jwt import GATEWAY, GATEWAY_KEY, public_pem

TOKENS = JwtUpstreamTokenIssuer(GATEWAY, GATEWAY_KEY)


@dataclass(frozen=True)
class Received:
    headers: Headers
    message: dict[str, Any]
    caller: VerifiedCaller | None  # None: no valid token, so answered 401

    @property
    def token(self) -> str:
        return self.headers.get("authorization", "").removeprefix("Bearer ")


@dataclass
class TokenCheckingServer:
    """Passes a request on to `app` only with a token made for this very server.

    Tool calls wait until `meet` of them are here, so a test can prove that they overlapped.
    """

    app: ASGIApp
    meet: int = 1
    url: str = ""
    received: list[Received] = field(default_factory=list)
    _all_here: anyio.Event = field(default_factory=anyio.Event)

    @property
    def tool_calls(self) -> list[Received]:
        return [r for r in self.received if r.message.get("method") == "tools/call"]

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        body = b""
        more = True
        while more:
            part = await receive()
            body += part.get("body", b"")
            more = part.get("more_body", False)
        request = self._checked(Headers(scope=scope), json.loads(body or b"{}"))
        self.received.append(request)
        if request.caller is None:
            return await PlainTextResponse("unauthorized", 401)(scope, receive, send)
        if request.message.get("method") == "tools/call":
            await self._meet_the_others()
        unread: list[Message] = [{"type": "http.request", "body": body, "more_body": False}]

        async def replay() -> Message:
            return unread.pop() if unread else await receive()

        await self.app(scope, replay, send)

    def _checked(self, headers: Headers, message: dict[str, Any]) -> Received:
        verifier = JwtUpstreamTokenVerifier(GATEWAY, self.url, [public_pem(GATEWAY_KEY)])
        scheme, _, token = headers.get("authorization", "").partition(" ")
        try:
            caller = verifier.verify(token) if scheme == "Bearer" else None
        except InvalidUpstreamTokenError:
            caller = None
        return Received(headers, message, caller)

    async def _meet_the_others(self) -> None:
        if len(self.tool_calls) >= self.meet:
            self._all_here.set()
        with anyio.fail_after(10):
            await self._all_here.wait()


@contextmanager
def checking_tokens(app: ASGIApp, meet: int = 1) -> Iterator[TokenCheckingServer]:
    server = TokenCheckingServer(app, meet)
    with serving(server) as url:
        server.url = f"{url}/mcp"
        yield server
