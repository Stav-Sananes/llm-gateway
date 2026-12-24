"""Fake upstream MCP servers (sql and fs) that record every call they get.

They stand in for the demo servers in tests: the gateway talks real MCP over Streamable
HTTP to them, and the logs show which calls actually reached an upstream.
"""

import json
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum, auto
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import anyio
from mcp.server.mcpserver import MCPServer
from starlette.applications import Starlette
from starlette.types import ASGIApp, Receive, Scope, Send


@dataclass
class McpCallLog:
    calls: list[tuple[str, dict[str, Any]]] = field(default_factory=list)


def create_fake_sql_server(log: McpCallLog) -> Starlette:
    server = MCPServer("sql")

    @server.tool()
    def query(sql: str) -> str:
        """Run a read-only SQL query."""
        log.calls.append(("query", {"sql": sql}))
        return "id | total\n1  | 42"

    return server.streamable_http_app(stateless_http=True, json_response=True)


def create_fake_fs_server(log: McpCallLog) -> Starlette:
    server = MCPServer("fs")

    @server.tool()
    def write_file(path: str, content: str) -> str:
        """Write a text file."""
        log.calls.append(("write_file", {"path": path, "content": content}))
        return f"wrote {len(content)} bytes to {path}"

    @server.tool()
    def move_file(source: str, destination: str) -> str:
        """Move a file."""
        log.calls.append(("move_file", {"source": source, "destination": destination}))
        return "moved"

    @server.tool()
    def read_text_file(path: str) -> str:
        """Read a text file."""
        log.calls.append(("read_text_file", {"path": path}))
        raise ValueError(f"no such file: {path}")  # an MCP-level error result

    return server.streamable_http_app(stateless_http=True, json_response=True)


def slowed(app: ASGIApp, per_request_s: float) -> ASGIApp:
    """`app`, answering every HTTP request only after `per_request_s`.

    Each request stays under a per-read timeout, but one MCP operation is several requests
    (initialize, initialized, the call), so only an overall deadline stops it in time.
    """

    async def slow_app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            await anyio.sleep(per_request_s)
        await app(scope, receive, send)

    return slow_app


class Trouble(Enum):
    """What goes wrong around a `write_file` call on a `TroubledFs`."""

    GONE_BEFORE_THE_CALL = auto()  # stops listening once the session is set up
    DROPS_AFTER_RUNNING = auto()  # runs the call, then hangs up without answering
    RUNS_LATE = auto()  # runs the call, but only after LATE_S
    ANSWERS_503 = auto()
    ANSWERS_A_PROTOCOL_ERROR = auto()
    ANSWERS_NONSENSE = auto()  # a JSON-RPC result that is not a tool result
    BREAKS_ITS_SCHEMA = auto()
    LISTING_FAILS = auto()
    HAS_A_FREEZING_SCHEMA = auto()  # checking the result takes Python's `re` about 2 s
    HANGS_ON_GOODBYE = auto()  # answers the call, then never answers the session's DELETE


LATE_S = 1.0
WRITTEN = {"content": [{"type": "text", "text": "written"}]}
SERVER_TEXT = "db password is hunter2 " * 1000  # must never reach the audit chain


class TroubledFs(ThreadingHTTPServer):
    """An fs server that speaks just enough MCP by hand to misbehave in ways the SDK's won't.

    `log.calls` holds the calls that really ran, `methods` every JSON-RPC method received.
    """

    daemon_threads = True

    def __init__(self, trouble: Trouble) -> None:
        super().__init__(("127.0.0.1", 0), _TroubledHandler)
        self.trouble = trouble
        self.log = McpCallLog()
        self.methods: list[str] = []
        self.ran = threading.Event()  # set once a call has run

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_port}/mcp"

    def stop_listening(self) -> None:
        self.shutdown()
        self.socket.close()


@contextmanager
def troubled_fs(trouble: Trouble) -> Iterator[TroubledFs]:
    server = TroubledFs(trouble)
    threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
    try:
        yield server
    finally:
        server.stop_listening()


class _TroubledHandler(BaseHTTPRequestHandler):
    server: TroubledFs

    def do_POST(self) -> None:
        message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.methods.append(message["method"])
        match message["method"]:
            case "initialize":
                self._initialize(message)
            case "tools/list":
                self._list_tools(message)
            case "tools/call":
                self._call_tool(message)
            case _:
                if self.server.trouble is Trouble.GONE_BEFORE_THE_CALL:
                    self.server.stop_listening()
                self._send(202)

    def do_GET(self) -> None:
        self._send(405)

    def do_DELETE(self) -> None:
        time.sleep(5)

    def _initialize(self, message: dict[str, Any]) -> None:
        result = {
            "protocolVersion": message["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "fs", "version": "1"},
        }
        has_session = self.server.trouble is Trouble.HANGS_ON_GOODBYE
        self._answer(message, {"result": result}, {"mcp-session-id": "s1"} if has_session else {})

    def _list_tools(self, message: dict[str, Any]) -> None:
        if self.server.trouble is Trouble.LISTING_FAILS:
            return self._send(500)
        field_schema = (
            {"type": "string", "pattern": "^(a+)+$"}
            if self.server.trouble is Trouble.HAS_A_FREEZING_SCHEMA
            else {"type": "integer"}
        )
        output_schema = {"type": "object", "properties": {"n": field_schema}}
        tool = {"name": "write_file", "inputSchema": {"type": "object"}}
        self._answer(message, {"result": {"tools": [tool | {"outputSchema": output_schema}]}})

    def _call_tool(self, message: dict[str, Any]) -> None:
        trouble = self.server.trouble
        if trouble is Trouble.RUNS_LATE:
            time.sleep(LATE_S)
        self.server.log.calls.append((message["params"]["name"], message["params"]["arguments"]))
        self.server.ran.set()
        match trouble:
            case Trouble.DROPS_AFTER_RUNNING | Trouble.RUNS_LATE:
                self.close_connection = True
            case Trouble.ANSWERS_503:
                self._send(503, SERVER_TEXT.encode())
            case Trouble.ANSWERS_A_PROTOCOL_ERROR:
                self._answer(message, {"error": {"code": -32050, "message": SERVER_TEXT}})
            case Trouble.ANSWERS_NONSENSE:
                self._answer(message, {"result": {"content": SERVER_TEXT}})
            case Trouble.BREAKS_ITS_SCHEMA:
                self._answer(message, {"result": WRITTEN | {"structuredContent": {"n": "one"}}})
            case Trouble.HAS_A_FREEZING_SCHEMA:
                value = "a" * 26 + "!"
                self._answer(message, {"result": WRITTEN | {"structuredContent": {"n": value}}})
            case _:
                self._answer(message, {"result": WRITTEN})

    def _answer(
        self, message: dict[str, Any], body: dict[str, Any], headers: dict[str, str] | None = None
    ) -> None:
        payload = {"jsonrpc": "2.0", "id": message["id"]} | body
        self._send(200, json.dumps(payload).encode(), headers)

    def _send(self, status: int, body: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:
        """Quiet: the tests read `log` and `methods` instead."""
