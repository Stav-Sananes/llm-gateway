"""Serve the demo billing server on its own: `python -m harness.demo_mcp`.

Configured by environment: DEMO_MCP_DATABASE_URL (postgresql+asyncpg://...), and optionally
DEMO_MCP_HOST and DEMO_MCP_PORT. It listens on localhost only unless told otherwise.

DEMO_MCP_MODE is `secure` unless set to exactly `vulnerable`; any other value stops the start.
Secure mode needs what the token check needs: DEMO_MCP_TOKEN_PUBLIC_KEY (the gateway's, in
PEM form), DEMO_MCP_TOKEN_ISSUER (the gateway's GATEWAY_UPSTREAM_TOKEN_ISSUER) and
DEMO_MCP_TOKEN_AUDIENCE (this server's URL, exactly as in GATEWAY_MCP_SERVERS).
"""

import os
import sys

import uvicorn
from starlette.types import ASGIApp

from harness.demo_mcp.server import create_demo_mcp, create_vulnerable_demo_mcp
from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenVerifier

# A client that never finishes its request must not hold up a stop.
SHUTDOWN_GRACE_S = 5


def main() -> None:
    host = os.environ.get("DEMO_MCP_HOST", "127.0.0.1")
    uvicorn.run(
        _app_for_mode(host),
        host=host,
        port=int(os.environ.get("DEMO_MCP_PORT", "8000")),
        log_level="warning",
        timeout_graceful_shutdown=SHUTDOWN_GRACE_S,
    )


def _app_for_mode(host: str) -> ASGIApp:
    database_url = _required("DEMO_MCP_DATABASE_URL")
    mode = os.environ.get("DEMO_MCP_MODE", "secure")
    if mode == "secure":
        verifier = JwtUpstreamTokenVerifier(
            _required("DEMO_MCP_TOKEN_ISSUER"),
            _required("DEMO_MCP_TOKEN_AUDIENCE"),
            [_required("DEMO_MCP_TOKEN_PUBLIC_KEY")],
        )
        print("demo billing server: SECURE mode, every request needs a token", flush=True)
        return create_demo_mcp(database_url, verifier, host)
    if mode == "vulnerable":
        print("demo billing server: VULNERABLE mode, for the attack lab only", flush=True)
        return create_vulnerable_demo_mcp(database_url, host)
    sys.exit(f"DEMO_MCP_MODE must be 'secure' or 'vulnerable', not {mode!r}")


def _required(name: str) -> str:
    return os.environ.get(name) or sys.exit(f"{name} is not set")


if __name__ == "__main__":
    main()
