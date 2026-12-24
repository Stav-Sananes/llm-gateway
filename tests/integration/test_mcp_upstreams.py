"""The MCP upstream adapter, talking real MCP over Streamable HTTP to fake servers."""

import logging
import math
import threading
import time
import tracemalloc
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import anyio
import httpx
import pytest
from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.mcpserver import Context, MCPServer
from starlette.responses import JSONResponse, RedirectResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from harness.fake_mcp import (
    FLOOD_BYTES,
    LATE_S,
    Flood,
    McpCallLog,
    Trouble,
    create_fake_fs_server,
    create_fake_sql_server,
    flooding_fs,
    slowed,
    troubled_fs,
)
from llm_gateway.limits.answer_room import MIB, SMALL_ANSWERS, AnswerRoom
from llm_gateway.providers.mcp_upstreams import HttpMcpUpstreams
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import (
    MAX_TOOLS_PER_SERVER,
    OutcomeUnknownError,
    ToolResult,
    UnknownToolError,
    UpstreamUnavailableError,
)
from tests.support.servers import serving, silent_local_url, unused_local_url
from tests.support.token_checking import TOKENS, checking_tokens

pytestmark = pytest.mark.anyio

ACME = Tenant(UUID(int=1), "acme")

# Every request to a slow server takes 0.6 s, under the 1 s timeout; a whole operation (three
# requests) takes 1.8 s, over it.
SLOW_REQUEST_S, DEADLINE_S = 0.6, 1.0


@pytest.fixture
def sql_log() -> McpCallLog:
    return McpCallLog()


@pytest.fixture
def sql_url(sql_log: McpCallLog) -> Iterator[str]:
    with serving(create_fake_sql_server(sql_log)) as url:
        yield f"{url}/mcp"


@pytest.fixture
def fs_url() -> Iterator[str]:
    with serving(create_fake_fs_server(McpCallLog())) as url:
        yield f"{url}/mcp"


async def test_lists_every_servers_tools(sql_url: str, fs_url: str) -> None:
    upstreams = HttpMcpUpstreams({"sql": sql_url, "fs": fs_url}, timeout_s=5)

    names = sorted(spec.qualified_name for spec in await upstreams.list_tools(ACME))

    assert names == ["fs__move_file", "fs__read_text_file", "fs__write_file", "sql__query"]


async def test_an_unreachable_server_is_left_out_of_the_list(sql_url: str) -> None:
    upstreams = HttpMcpUpstreams({"sql": sql_url, "gone": unused_local_url()}, timeout_s=5)

    assert [spec.qualified_name for spec in await upstreams.list_tools(ACME)] == ["sql__query"]


async def test_a_call_reaches_the_server_and_comes_back_as_plain_data(
    sql_url: str, sql_log: McpCallLog
) -> None:
    upstreams = HttpMcpUpstreams({"sql": sql_url}, timeout_s=5)

    result = await upstreams.call(ACME, "sql", "query", {"sql": "SELECT 1"})

    assert sql_log.calls == [("query", {"sql": "SELECT 1"})]
    assert not result.is_error
    assert result.content[0] == {"type": "text", "text": "id | total\n1  | 42"}
    assert result.structured_content == {"result": "id | total\n1  | 42"}


async def test_a_tool_failing_on_the_server_is_an_error_result_not_an_outage(fs_url: str) -> None:
    upstreams = HttpMcpUpstreams({"fs": fs_url}, timeout_s=5)

    result = await upstreams.call(ACME, "fs", "read_text_file", {"path": "/nope"})

    assert result.is_error


async def test_an_unknown_server_is_an_unknown_tool() -> None:
    with pytest.raises(UnknownToolError):
        await HttpMcpUpstreams({}, timeout_s=5).call(ACME, "nope", "x", {})


async def test_an_unreachable_server_is_unavailable() -> None:
    upstreams = HttpMcpUpstreams({"gone": unused_local_url()}, timeout_s=5)

    with pytest.raises(UpstreamUnavailableError, match=r"^gone: ConnectError$"):
        await upstreams.call(ACME, "gone", "x", {})


async def test_a_hung_server_is_given_up_on_at_the_deadline() -> None:
    started = time.monotonic()
    with silent_local_url() as url:
        upstreams = HttpMcpUpstreams({"hung": url}, timeout_s=0.5)
        with pytest.raises(UpstreamUnavailableError):
            await upstreams.call(ACME, "hung", "x", {})

    assert time.monotonic() - started < 3.0


async def test_a_slow_server_is_given_up_on_at_the_overall_deadline(sql_log: McpCallLog) -> None:
    with serving(slowed(create_fake_sql_server(sql_log), SLOW_REQUEST_S)) as url:
        upstreams = HttpMcpUpstreams({"slow": f"{url}/mcp"}, timeout_s=DEADLINE_S)
        started = time.monotonic()
        with pytest.raises(UpstreamUnavailableError):
            await upstreams.call(ACME, "slow", "query", {"sql": "SELECT 1"})

    assert time.monotonic() - started < DEADLINE_S + 0.4
    assert sql_log.calls == []  # the deadline passed while the session was being set up


async def test_a_slow_server_is_left_out_of_the_list_at_the_deadline(fs_url: str) -> None:
    with serving(slowed(create_fake_sql_server(McpCallLog()), SLOW_REQUEST_S)) as url:
        upstreams = HttpMcpUpstreams({"slow": f"{url}/mcp", "fs": fs_url}, timeout_s=DEADLINE_S)
        started = time.monotonic()
        tools = await upstreams.list_tools(ACME)

    assert time.monotonic() - started < DEADLINE_S + 0.4
    assert {spec.server for spec in tools} == {"fs"}


async def test_a_hung_server_does_not_hide_the_others(sql_url: str) -> None:
    with silent_local_url() as url:
        upstreams = HttpMcpUpstreams({"hung": url, "sql": sql_url}, timeout_s=0.5)
        tools = await upstreams.list_tools(ACME)

    assert [spec.qualified_name for spec in tools] == ["sql__query"]


@pytest.mark.parametrize("name", ["a__b", "", "a_"])
def test_server_names_that_would_break_tool_names_are_refused(name: str) -> None:
    with pytest.raises(ValueError, match="must be non-empty"):
        HttpMcpUpstreams({name: "http://x"}, timeout_s=5)


def paging_server(pages: int, per_page: int) -> ASGIApp:
    async def list_tools(ctx: Any, params: types.PaginatedRequestParams | None) -> Any:
        page = int(params.cursor) if params and params.cursor else 0
        hints = types.ToolAnnotations(read_only_hint=True)
        tools = [
            types.Tool(name=f"t{page}_{n}", input_schema={"type": "object"}, annotations=hints)
            for n in range(per_page)
        ]
        more = str(page + 1) if page + 1 < pages else None
        return types.ListToolsResult(tools=tools, next_cursor=more)

    server: Server[Any] = Server("paging", on_list_tools=list_tools)
    return server.streamable_http_app(stateless_http=True, json_response=True)


async def test_one_servers_tools_come_from_every_page_with_their_annotations() -> None:
    with serving(paging_server(pages=3, per_page=2)) as url:
        tools = await HttpMcpUpstreams({"fs": f"{url}/mcp"}, 5).tools_of(ACME, "fs")

    assert [tool.name for tool in tools] == ["t0_0", "t0_1", "t1_0", "t1_1", "t2_0", "t2_1"]
    assert tools[0].annotations == {"readOnlyHint": True}


async def test_an_endless_list_is_cut_at_the_limit(caplog: pytest.LogCaptureFixture) -> None:
    with serving(paging_server(pages=1_000_000, per_page=100)) as url:
        tools = await HttpMcpUpstreams({"fs": f"{url}/mcp"}, 5).tools_of(ACME, "fs")

    assert len(tools) == MAX_TOOLS_PER_SERVER
    assert "the rest are left out" in caplog.text


async def test_the_tools_of_a_server_that_is_unknown_or_down_are_an_error() -> None:
    upstreams = HttpMcpUpstreams({"gone": unused_local_url()}, timeout_s=5)

    with pytest.raises(UnknownToolError):
        await upstreams.tools_of(ACME, "nope")
    with pytest.raises(UpstreamUnavailableError, match=r"^ConnectError$"):
        await upstreams.tools_of(ACME, "gone")


@pytest.mark.parametrize("within_s", [0.3, 0, -1])
async def test_a_servers_tools_are_waited_for_only_as_long_as_the_caller_can(
    within_s: float,
) -> None:
    started = time.monotonic()
    with silent_local_url() as url, pytest.raises(UpstreamUnavailableError, match="TimeoutError"):
        await HttpMcpUpstreams({"hung": url}, 30).tools_of(ACME, "hung", within_s)

    assert time.monotonic() - started < 3


# Did the call run? `ran` is what the server really did, whatever the gateway was told.

WRITE = {"path": "/sandbox/a", "content": "pay 100"}
RAN_ONCE = [("write_file", WRITE)]


async def write(url: str, timeout_s: float = 5, within_s: float = math.inf) -> ToolResult:
    upstreams = HttpMcpUpstreams({"fs": url}, timeout_s)
    return await upstreams.call(ACME, "fs", "write_file", WRITE, within_s)


async def test_a_server_gone_before_the_call_is_sent_is_unavailable() -> None:
    with (
        troubled_fs(Trouble.GONE_BEFORE_THE_CALL) as fs,
        pytest.raises(UpstreamUnavailableError, match=r"^fs: ConnectError$"),
    ):
        await write(fs.url)

    assert fs.methods == ["initialize", "notifications/initialized"]
    assert fs.log.calls == []


@pytest.mark.parametrize(
    ("trouble", "cause"),
    [
        (Trouble.DROPS_AFTER_RUNNING, "fs: RemoteProtocolError"),
        (Trouble.ANSWERS_503, "fs: MCP error -32603, HTTP 503"),
        (Trouble.ANSWERS_A_PROTOCOL_ERROR, "fs: MCP error -32050"),
        (Trouble.ANSWERS_NONSENSE, "fs: ValidationError"),
    ],
)
async def test_a_sent_call_without_a_usable_answer_has_an_unknown_outcome(
    trouble: Trouble, cause: str
) -> None:
    with troubled_fs(trouble) as fs, pytest.raises(OutcomeUnknownError) as raised:
        await write(fs.url)

    assert str(raised.value) == cause  # and none of the server's own text
    assert fs.log.calls == RAN_ONCE


async def test_a_call_that_finishes_after_the_deadline_has_an_unknown_outcome() -> None:
    with troubled_fs(Trouble.RUNS_LATE) as fs:
        with pytest.raises(OutcomeUnknownError, match=r"^fs: TimeoutError$"):
            await write(fs.url, timeout_s=LATE_S / 2)
        ran_by_the_deadline = list(fs.log.calls)
        assert await anyio.to_thread.run_sync(fs.ran.wait, LATE_S * 3)

    assert ran_by_the_deadline == []
    assert fs.log.calls == RAN_ONCE


@pytest.mark.parametrize(
    "trouble", [Trouble.BREAKS_ITS_SCHEMA, Trouble.LISTING_FAILS, Trouble.HAS_A_FREEZING_SCHEMA]
)
async def test_an_answer_is_returned_without_asking_for_the_tools_schema(trouble: Trouble) -> None:
    # Fails if an SDK update brings back validation against the server's own schema.
    with troubled_fs(trouble) as fs:
        result = await write(fs.url)

    assert result.content == ({"type": "text", "text": "written"},)
    assert fs.log.calls == RAN_ONCE
    assert fs.methods == ["initialize", "notifications/initialized", "tools/call"]


async def test_an_answer_is_returned_even_if_the_session_cannot_be_closed() -> None:
    with troubled_fs(Trouble.HANGS_ON_GOODBYE) as fs:
        result = await write(fs.url, timeout_s=1)

    assert result.content == ({"type": "text", "text": "written"},)
    assert fs.log.calls == RAN_ONCE


async def test_a_servers_schema_cannot_freeze_the_event_loop() -> None:
    longest_pause = 0.0

    async def watch_the_loop() -> None:
        nonlocal longest_pause
        while True:
            before = time.monotonic()
            await anyio.sleep(0.01)
            longest_pause = max(longest_pause, time.monotonic() - before)

    with troubled_fs(Trouble.HAS_A_FREEZING_SCHEMA) as fs:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(watch_the_loop)
            await write(fs.url)
            await anyio.sleep(0.02)  # let the watcher see a pause that has just ended
            tasks.cancel_scope.cancel()

    assert longest_pause < 0.5  # running the schema's pattern takes about 2 s


# How much of an answer does the gateway take in?

OVER_THE_LIMIT = "ResponseTooLargeError, response over 2162688 bytes"  # 2 x 1 MiB + 64 KiB
OVER_THE_LIMIT_AS_EVENTS = "MCP error -32000, response over 2162688 bytes"
FLOODS = [
    pytest.param(Flood.CONTENT_LENGTH, OVER_THE_LIMIT, id="CONTENT_LENGTH"),
    pytest.param(Flood.CHUNKED, OVER_THE_LIMIT, id="CHUNKED"),
    pytest.param(Flood.ONE_EVENT, OVER_THE_LIMIT_AS_EVENTS, id="ONE_EVENT"),
    pytest.param(Flood.MANY_EVENTS, OVER_THE_LIMIT_AS_EVENTS, id="MANY_EVENTS"),
    pytest.param(Flood.GZIP, OVER_THE_LIMIT, id="GZIP"),
    pytest.param(Flood.AFTER_THE_GZIP_END, OVER_THE_LIMIT, id="AFTER_THE_GZIP_END"),
    pytest.param(
        Flood.AFTER_THE_INNER_GZIP_END, "StackedEncodingsError", id="AFTER_THE_INNER_GZIP_END"
    ),
    pytest.param(
        Flood.PAST_ITS_CONTENT_LENGTH, "MCP error -32700", id="PAST_ITS_CONTENT_LENGTH"
    ),  # cut at the length it declared
]


@pytest.fixture
async def small_memory(sql_url: str) -> AsyncIterator[None]:
    """Fails the test if this process ever held a good part of a flood."""
    # First an ordinary call, because the SDK loads much of itself on first use.
    await HttpMcpUpstreams({"sql": sql_url}, 5).call(ACME, "sql", "query", {"sql": "SELECT 1"})
    tracemalloc.start()
    try:
        yield
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < FLOOD_BYTES / 4, f"held {peak / MIB:.0f} MiB at once"


@pytest.mark.usefixtures("small_memory")
@pytest.mark.parametrize(("flood", "cause"), FLOODS)
async def test_a_huge_answer_to_a_call_is_cut_off_and_the_call_may_have_run(
    flood: Flood, cause: str
) -> None:
    with flooding_fs(flood, "tools/call") as fs, pytest.raises(OutcomeUnknownError) as raised:
        await write(fs.url)

    assert str(raised.value) == f"fs: {cause}"
    assert fs.log.calls == RAN_ONCE
    assert fs.flood_bytes_sent < FLOOD_BYTES / 4


@pytest.mark.usefixtures("small_memory")
@pytest.mark.parametrize("method", ["initialize", "tools/list"])
@pytest.mark.parametrize(("flood", "cause"), FLOODS)
async def test_a_server_with_a_huge_answer_is_left_out_of_the_list(
    method: str, flood: Flood, cause: str, sql_url: str, caplog: pytest.LogCaptureFixture
) -> None:
    with flooding_fs(flood, method) as fs:
        tools = await HttpMcpUpstreams({"fs": fs.url, "sql": sql_url}, 5).list_tools(ACME)

    assert {spec.server for spec in tools} == {"sql"}
    [left_out] = [r.getMessage() for r in caplog.records if r.name.startswith("llm_gateway")]
    assert left_out == f"MCP server fs left out of the tool list: {cause}"


async def test_a_huge_answer_before_the_call_means_it_was_not_sent() -> None:
    with (
        flooding_fs(Flood.CHUNKED, "initialize") as fs,
        pytest.raises(UpstreamUnavailableError, match="response over 2162688 bytes"),
    ):
        await write(fs.url)

    assert fs.log.calls == []


@pytest.mark.parametrize("as_json", [True, False], ids=["json", "events"])
@pytest.mark.parametrize(
    ("text_bytes", "arrives"), [(1000, True), (1024, True), (40 * 1024, False)]
)
async def test_a_result_at_the_limit_arrives_even_when_the_server_sends_it_twice(
    text_bytes: int, arrives: bool, as_json: bool
) -> None:
    server = MCPServer("fs")

    @server.tool()
    def read() -> str:
        return "x" * text_bytes  # the SDK sends it as content and as structured content

    app = server.streamable_http_app(stateless_http=True, json_response=as_json)
    with serving(app) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 5, max_result_bytes=1024)
        if arrives:
            result = await upstreams.call(ACME, "fs", "read", {})
            assert result.structured_content == {"result": "x" * text_bytes}
        else:
            with pytest.raises(OutcomeUnknownError, match="response over 67584 bytes"):
                await upstreams.call(ACME, "fs", "read", {})


# Large answers wait for room in memory. The tool has run by then.


class LargeAnswers:
    """An MCP server with a large or a small answer, as the caller asks. `ran` counts calls."""

    def __init__(self) -> None:
        self.ran = 0
        self.gate = threading.Event()
        self._server = MCPServer("fs")
        self._server.tool()(self.read)
        self._server.tool()(self.talk)

    async def read(self, size: int) -> list[int]:
        self.ran += 1
        return [0] * size

    async def talk(self, ctx: Context) -> str:
        """Says much on the way to a small answer, then goes silent for a while."""
        await ctx.info("x" * 2 * SMALL_ANSWERS)
        await anyio.to_thread.run_sync(self.gate.wait, 5)
        return "done"

    def app(self, *, as_json: bool = True) -> ASGIApp:
        return self._server.streamable_http_app(stateless_http=True, json_response=as_json)


GLOBEX = Tenant(UUID(int=2), "globex")
MANY = 20_000  # numbers, sent twice: about 3 MiB once unpacked


@asynccontextmanager
async def no_room_for(tenant: Tenant, room: AnswerRoom) -> AsyncIterator[None]:
    taken = anyio.Event()

    async def another_request() -> None:
        async with room.reading(tenant.id) as reading:
            await reading.response().take_in(b"x" * (SMALL_ANSWERS + 1))
            taken.set()
            await anyio.sleep_forever()

    async with anyio.create_task_group() as tasks:
        tasks.start_soon(another_request)
        await taken.wait()
        yield
        tasks.cancel_scope.cancel()


async def test_a_large_answer_without_room_may_have_run_and_a_small_one_needs_none() -> None:
    server, room = LargeAnswers(), AnswerRoom(wait_s=0.1)
    with serving(server.app()) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 5, room=room)
        async with no_room_for(ACME, room):
            with pytest.raises(OutcomeUnknownError) as raised:
                await upstreams.call(ACME, "fs", "read", {"size": MANY})
            small = await upstreams.call(ACME, "fs", "read", {"size": 3})
            other_tenant = await upstreams.call(GLOBEX, "fs", "read", {"size": MANY})
        later = await upstreams.call(ACME, "fs", "read", {"size": MANY})

    assert str(raised.value) == (
        "fs: AnswerRefusedError, no room for a large answer: no turn within 0.1 s"
    )
    assert server.ran == 4
    assert small.structured_content == {"result": [0, 0, 0]}
    assert other_tenant == later
    assert room.tenants == 0


async def test_waiting_for_room_ends_with_the_time_the_call_was_given() -> None:
    server, room = LargeAnswers(), AnswerRoom(wait_s=60)
    with serving(server.app()) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 30, room=room)
        async with no_room_for(ACME, room):
            started = time.monotonic()
            with pytest.raises(OutcomeUnknownError, match="TimeoutError"):
                await upstreams.call(ACME, "fs", "read", {"size": MANY}, within_s=1)
            assert time.monotonic() - started < 4

    assert room.tenants == 0


async def test_an_answer_that_would_unpack_too_large_is_not_unpacked_and_may_have_run() -> None:
    server = LargeAnswers()
    with serving(server.app()) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 5, room=AnswerRoom(largest=MIB))
        with pytest.raises(OutcomeUnknownError, match="answer over 1 MiB once unpacked"):
            await upstreams.call(ACME, "fs", "read", {"size": MANY})

    assert server.ran == 1


def stalling_in(method: str, before: bytes = b"") -> ASGIApp:
    """Sends the start of a large answer to `method`, then nothing. With an event `before` it,
    the answer is an event stream."""
    [app] = servers_with_long_lists(10)

    async def asgi(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await app(scope, receive, send)
        request = await receive()
        if method.encode() not in request["body"]:

            async def again() -> Message:
                return request

            return await app(scope, again, send)
        media_type = b"text/event-stream" if before else b"application/json"
        headers = [(b"content-type", media_type)]
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        for part in (before, b"data: " + b"x" * MIB):
            await send({"type": "http.response.body", "body": part, "more_body": True})
        await anyio.sleep(15)

    return asgi


@pytest.mark.parametrize("method", ["tools/call", "tools/list"])
async def test_a_server_that_stalls_in_a_large_answer_does_not_keep_its_room(method: str) -> None:
    room = AnswerRoom(read_within_s=0.2)
    with serving(stalling_in(method)) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 12, room=room)
        started = time.monotonic()
        with pytest.raises((OutcomeUnknownError, UpstreamUnavailableError), match="TimeoutError"):
            if method == "tools/call":
                await upstreams.call(ACME, "fs", "read", {})
            else:
                await upstreams.tools_of(ACME, "fs")
        assert time.monotonic() - started < 8

    assert room.tenants == 0


async def test_a_refused_event_stream_is_not_resumed() -> None:
    note = '{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":1}}'
    offer = f"id: 1\nretry: 60000\ndata: {note}\n\n".encode()  # to go on in a minute
    with serving(stalling_in("tools/call", before=offer)) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 12, room=AnswerRoom(largest=MIB))
        started = time.monotonic()
        with pytest.raises(OutcomeUnknownError, match="answer over 1 MiB once unpacked"):
            await upstreams.call(ACME, "fs", "read", {})

    assert time.monotonic() - started < 8


async def test_a_long_message_on_the_way_to_an_answer_keeps_no_room() -> None:
    server, room = LargeAnswers(), AnswerRoom(read_within_s=1)
    with serving(server.app(as_json=False)) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 10, room=room)
        async with anyio.create_task_group() as tasks:
            threading.Timer(2, server.gate.set).start()  # longer than an answer may take
            tasks.start_soon(upstreams.call, ACME, "fs", "talk", {})
            await anyio.sleep(1.5)
            assert room.tenants == 0


def servers_with_long_lists(*description_sizes: int) -> list[ASGIApp]:
    apps: list[ASGIApp] = []
    for size in description_sizes:
        server = MCPServer("fs")
        server.add_tool(lambda: "", name="read", description="x" * size)
        apps.append(server.streamable_http_app(stateless_http=True, json_response=True))
    return apps


async def test_large_lists_of_several_servers_share_the_room_of_one_answer(
    caplog: pytest.LogCaptureFixture,
) -> None:
    a, b, c = servers_with_long_lists(200_000, 250_000, 10)
    room = AnswerRoom(largest=3 * MIB // 2)
    with serving(a) as url_a, serving(b) as url_b, serving(c) as url_c:
        servers = {name: f"{url}/mcp" for name, url in (("a", url_a), ("b", url_b), ("c", url_c))}
        tools = await HttpMcpUpstreams(servers, 5, room=room).list_tools(ACME)

    assert [tool.server for tool in tools] == ["a", "c"]
    assert "server b left out of the tool list: all lists together are too large" in caplog.text
    assert room.tenants == 0


async def test_a_large_list_without_room_leaves_its_server_out_or_stops_the_check(
    caplog: pytest.LogCaptureFixture,
) -> None:
    large, small = servers_with_long_lists(700_000, 10)
    room = AnswerRoom(wait_s=0.1)
    with serving(large) as large_url, serving(small) as small_url:
        servers = {"large": f"{large_url}/mcp", "small": f"{small_url}/mcp"}
        upstreams = HttpMcpUpstreams(servers, 5, room=room)
        async with no_room_for(ACME, room):
            tools = await upstreams.list_tools(ACME)
            with pytest.raises(UpstreamUnavailableError, match="no room for a large answer"):
                await upstreams.tools_of(ACME, "large")

    assert [tool.server for tool in tools] == ["small"]
    assert "server large left out of the tool list: AnswerRefusedError, no room" in caplog.text


async def test_endless_empty_pages_of_a_list_are_limited_together() -> None:
    with serving(paging_server(pages=1_000_000, per_page=0)) as url:
        upstreams = HttpMcpUpstreams({"fs": f"{url}/mcp"}, 20, max_result_bytes=0)
        with pytest.raises(UpstreamUnavailableError, match="response over 65536 bytes"):
            await upstreams.tools_of(ACME, "fs")


# Which tenant is the request for? The server learns it from a signed token.

SELECT = {"sql": "SELECT 1"}


async def test_every_request_of_an_operation_carries_one_token_for_the_tenant() -> None:
    with checking_tokens(create_fake_sql_server(McpCallLog())) as sql:
        upstreams = HttpMcpUpstreams({"sql": sql.url}, 5, TOKENS)
        assert len(await upstreams.list_tools(ACME)) == 1
        listing = list(sql.received)
        await upstreams.call(ACME, "sql", "query", SELECT)
        call = sql.received[len(listing) :]

    assert [r.message["method"] for r in call][-1] == "tools/call"
    assert {r.caller and r.caller.tenant for r in sql.received} == {ACME}
    assert len({r.token for r in listing}) == len({r.token for r in call}) == 1
    assert listing[0].token != call[0].token


async def test_the_answer_comes_with_the_token_that_its_server_was_sent() -> None:
    # So that the gateway can look for it in the answer.
    with checking_tokens(create_fake_sql_server(McpCallLog())) as sql:
        result = await HttpMcpUpstreams({"sql": sql.url}, 5, TOKENS).call(
            ACME, "sql", "query", SELECT
        )

    [call] = sql.tool_calls
    assert result.sent_token == call.token
    assert call.token not in repr(result)


async def test_a_token_for_one_server_is_refused_by_another() -> None:
    log = McpCallLog()
    with (
        checking_tokens(create_fake_sql_server(McpCallLog())) as sql,
        checking_tokens(create_fake_sql_server(log)) as other,
    ):
        await HttpMcpUpstreams({"sql": sql.url}, 5, TOKENS).call(ACME, "sql", "query", SELECT)
        [stolen] = sql.tool_calls
        async with httpx.AsyncClient(headers=stolen.headers.items()) as thief:
            replayed = [await thief.post(url, json=stolen.message) for url in (other.url, sql.url)]

    assert [r.status_code for r in replayed] == [401, 200]
    assert log.calls == []


def redirecting(app: ASGIApp, method: bytes, location: str, status: int) -> ASGIApp:
    """`app`, but a request that names the JSON-RPC `method` is sent on to `location`."""

    async def redirecting_app(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await app(scope, receive, send)
        message = await receive()
        if method in message.get("body", b""):
            return await RedirectResponse(location, status)(scope, receive, send)

        async def replay() -> Message:
            return message

        await app(scope, replay, send)

    return redirecting_app


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost"])  # another port, another host
@pytest.mark.parametrize("status", [302, 307, 308])
@pytest.mark.parametrize("method", [b"initialize", b"tools/list", b"tools/call"])
async def test_a_redirect_elsewhere_delivers_neither_the_token_nor_the_arguments(
    method: bytes, status: int, host: str
) -> None:
    with checking_tokens(create_fake_sql_server(McpCallLog())) as elsewhere:
        location = elsewhere.url.replace("127.0.0.1", host)
        app = redirecting(create_fake_sql_server(McpCallLog()), method, location, status)
        with serving(app) as url:
            upstreams = HttpMcpUpstreams({"sql": f"{url}/mcp"}, 5, TOKENS)
            if method != b"tools/call":
                assert await upstreams.list_tools(ACME) == []
            if method != b"tools/list":
                with pytest.raises(
                    (UpstreamUnavailableError, OutcomeUnknownError), match="RedirectRefusedError"
                ):
                    await upstreams.call(ACME, "sql", "query", SELECT)
        assert elsewhere.received == []

        async with httpx.AsyncClient() as client:  # it would have noticed
            await client.post(location, json={})
        assert len(elsewhere.received) == 1


async def test_a_redirect_on_the_same_server_is_refused_with_a_clear_cause(
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = redirecting(create_fake_sql_server(McpCallLog()), b"initialize", "/mcp/", 307)
    with serving(app) as url:
        assert await HttpMcpUpstreams({"sql": f"{url}/mcp"}, 5).list_tools(ACME) == []

    assert "MCP server sql left out of the tool list: RedirectRefusedError" in caplog.text


class BrokenIssuer:
    def issue(self, tenant: Tenant, upstream: str) -> str:
        raise RuntimeError("the key is hunter2")


async def test_without_a_token_nothing_is_sent(caplog: pytest.LogCaptureFixture) -> None:
    with checking_tokens(create_fake_sql_server(McpCallLog())) as sql:
        upstreams = HttpMcpUpstreams({"sql": sql.url}, 5, BrokenIssuer())
        with pytest.raises(UpstreamUnavailableError, match=r"^sql: RuntimeError$"):
            await upstreams.call(ACME, "sql", "query", SELECT)
        assert await upstreams.list_tools(ACME) == []

    assert sql.received == []
    assert "left out of the tool list" in caplog.text and "hunter2" not in caplog.text


async def test_a_server_that_repeats_the_token_in_an_error_does_not_get_it_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[str] = []

    async def repeats_the_token(scope: Scope, receive: Receive, send: Send) -> None:
        seen.append(dict(scope["headers"])[b"authorization"].decode())
        error = {"code": -32001, "message": f"bad token {seen[-1]}"}
        body = {"jsonrpc": "2.0", "id": 1, "error": error}
        await JSONResponse(body, 400)(scope, receive, send)

    with serving(repeats_the_token) as url, caplog.at_level(logging.INFO):
        upstreams = HttpMcpUpstreams({"sql": f"{url}/mcp"}, 5, TOKENS)
        assert await upstreams.list_tools(ACME) == []
        with pytest.raises(UpstreamUnavailableError) as raised:
            await upstreams.call(ACME, "sql", "query", SELECT)

    assert seen and "left out of the tool list" in caplog.text
    assert not any(token in caplog.text + str(raised.value) for token in seen)


async def test_without_an_issuer_no_token_is_sent() -> None:
    with (
        checking_tokens(create_fake_sql_server(McpCallLog())) as sql,
        pytest.raises(UpstreamUnavailableError, match="HTTP 401"),
    ):
        await HttpMcpUpstreams({"sql": sql.url}, 5).call(ACME, "sql", "query", SELECT)

    assert sql.received and all("authorization" not in r.headers for r in sql.received)


def test_a_url_with_a_password_would_replace_the_token_so_it_is_refused() -> None:
    servers = {"sql": "http://user:hunter2@sql/mcp"}

    HttpMcpUpstreams(servers, 5)  # fine without tokens
    with pytest.raises(ValueError, match=r"user name or password.*\['sql'\]") as raised:
        HttpMcpUpstreams(servers, 5, TOKENS)
    assert "hunter2" not in str(raised.value)


async def test_a_caller_with_less_time_than_the_timeout_gets_its_answer_sooner() -> None:
    with silent_local_url() as url, pytest.raises(UpstreamUnavailableError):
        started = time.monotonic()
        try:
            await write(url, timeout_s=30, within_s=0.2)
        finally:
            assert time.monotonic() - started < 10


async def test_a_call_with_no_time_left_is_not_sent() -> None:
    with troubled_fs(Trouble.RUNS_LATE) as fs, pytest.raises(UpstreamUnavailableError):
        await write(fs.url, within_s=-1)

    assert fs.log.calls == []
