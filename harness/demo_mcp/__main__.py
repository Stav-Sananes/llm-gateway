"""Serve the demo billing server on its own: `python -m harness.demo_mcp`.

Configured by environment: DEMO_MCP_DATABASE_URL (postgresql+asyncpg://...), and optionally
DEMO_MCP_HOST and DEMO_MCP_PORT. It listens on localhost only unless told otherwise.
"""

import os

import uvicorn

from harness.demo_mcp.server import create_demo_mcp

# A client that never finishes its request must not hold up a stop.
SHUTDOWN_GRACE_S = 5


def main() -> None:
    host = os.environ.get("DEMO_MCP_HOST", "127.0.0.1")
    uvicorn.run(
        create_demo_mcp(os.environ["DEMO_MCP_DATABASE_URL"], host=host),
        host=host,
        port=int(os.environ.get("DEMO_MCP_PORT", "8000")),
        log_level="warning",
        timeout_graceful_shutdown=SHUTDOWN_GRACE_S,
    )


if __name__ == "__main__":
    main()
