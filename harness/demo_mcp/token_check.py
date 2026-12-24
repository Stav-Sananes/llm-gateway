"""Lets a request in only with the gateway's signed token, and passes on who it speaks for."""

import logging

from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenVerifier
from llm_gateway.tenancy.upstream_token import InvalidUpstreamTokenError, VerifiedCaller

logger = logging.getLogger(__name__)

_CALLER = "billing.caller"


class TokenRequired:
    def __init__(self, app: ASGIApp, verifier: JwtUpstreamTokenVerifier) -> None:
        self._app = app
        self._verifier = verifier

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            try:
                caller = self._verifier.verify(_bearer_token(Headers(scope=scope)))
            except InvalidUpstreamTokenError as error:
                logger.warning("request refused: %s", error)  # the caller isn't told why
                refusal = PlainTextResponse("unauthorized", 401, {"WWW-Authenticate": "Bearer"})
                return await refusal(scope, receive, send)
            scope = {**scope, _CALLER: caller}
        await self._app(scope, receive, send)


def caller_of(request: Request | None) -> VerifiedCaller:
    caller = request.scope.get(_CALLER) if request else None
    if not isinstance(caller, VerifiedCaller):
        raise RuntimeError("the request did not come through TokenRequired")
    return caller


def _bearer_token(headers: Headers) -> str:
    sent = headers.getlist("authorization")
    scheme, _, token = sent[0].partition(" ") if len(sent) == 1 else ("", "", "")
    if scheme.lower() != "bearer":
        raise InvalidUpstreamTokenError("not exactly one bearer token")
    return token
