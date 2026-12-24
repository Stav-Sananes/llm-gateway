"""The MCP upstream adapter, talking real MCP over Streamable HTTP to fake servers."""

import time
from collections.abc import Iterator

import anyio
import pytest

from harness.fake_mcp import (
    LATE_S,
    McpCallLog,
    Trouble,
    create_fake_fs_server,
    create_fake_sql_server,
    slowed,
    troubled_fs,
)
from llm_gateway.providers.mcp_upstreams import HttpMcpUpstreams
from llm_gateway.tools.model import (
    OutcomeUnknownError,
    ToolResult,
    UnknownToolError,
    UpstreamUnavailableError,
)
from tests.support.servers import serving, silent_local_url, unused_local_url

pytestmark = pytest.mark.anyio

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

    names = sorted(spec.qualified_name for spec in await upstreams.list_tools())

    assert names == ["fs__move_file", "fs__read_text_file", "fs__write_file", "sql__query"]


async def test_an_unreachable_server_is_left_out_of_the_list(sql_url: str) -> None:
    upstreams = HttpMcpUpstreams({"sql": sql_url, "gone": unused_local_url()}, timeout_s=5)

    assert [spec.qualified_name for spec in await upstreams.list_tools()] == ["sql__query"]


async def test_a_call_reaches_the_server_and_comes_back_as_plain_data(
    sql_url: str, sql_log: McpCallLog
) -> None:
    upstreams = HttpMcpUpstreams({"sql": sql_url}, timeout_s=5)

    result = await upstreams.call("sql", "query", {"sql": "SELECT 1"})

    assert sql_log.calls == [("query", {"sql": "SELECT 1"})]
    assert not result.is_error
    assert result.content[0] == {"type": "text", "text": "id | total\n1  | 42"}
    assert result.structured_content == {"result": "id | total\n1  | 42"}


async def test_a_tool_failing_on_the_server_is_an_error_result_not_an_outage(fs_url: str) -> None:
    upstreams = HttpMcpUpstreams({"fs": fs_url}, timeout_s=5)

    result = await upstreams.call("fs", "read_text_file", {"path": "/nope"})

    assert result.is_error


async def test_an_unknown_server_is_an_unknown_tool() -> None:
    with pytest.raises(UnknownToolError):
        await HttpMcpUpstreams({}, timeout_s=5).call("nope", "x", {})


async def test_an_unreachable_server_is_unavailable() -> None:
    upstreams = HttpMcpUpstreams({"gone": unused_local_url()}, timeout_s=5)

    with pytest.raises(UpstreamUnavailableError, match=r"^gone: ConnectError$"):
        await upstreams.call("gone", "x", {})


async def test_a_hung_server_is_given_up_on_at_the_deadline() -> None:
    started = time.monotonic()
    with silent_local_url() as url:
        upstreams = HttpMcpUpstreams({"hung": url}, timeout_s=0.5)
        with pytest.raises(UpstreamUnavailableError):
            await upstreams.call("hung", "x", {})

    assert time.monotonic() - started < 3.0


async def test_a_slow_server_is_given_up_on_at_the_overall_deadline(sql_log: McpCallLog) -> None:
    with serving(slowed(create_fake_sql_server(sql_log), SLOW_REQUEST_S)) as url:
        upstreams = HttpMcpUpstreams({"slow": f"{url}/mcp"}, timeout_s=DEADLINE_S)
        started = time.monotonic()
        with pytest.raises(UpstreamUnavailableError):
            await upstreams.call("slow", "query", {"sql": "SELECT 1"})

    assert time.monotonic() - started < DEADLINE_S + 0.4
    assert sql_log.calls == []  # the deadline passed while the session was being set up


async def test_a_slow_server_is_left_out_of_the_list_at_the_deadline(fs_url: str) -> None:
    with serving(slowed(create_fake_sql_server(McpCallLog()), SLOW_REQUEST_S)) as url:
        upstreams = HttpMcpUpstreams({"slow": f"{url}/mcp", "fs": fs_url}, timeout_s=DEADLINE_S)
        started = time.monotonic()
        tools = await upstreams.list_tools()

    assert time.monotonic() - started < DEADLINE_S + 0.4
    assert {spec.server for spec in tools} == {"fs"}


async def test_a_hung_server_does_not_hide_the_others(sql_url: str) -> None:
    with silent_local_url() as url:
        upstreams = HttpMcpUpstreams({"hung": url, "sql": sql_url}, timeout_s=0.5)
        tools = await upstreams.list_tools()

    assert [spec.qualified_name for spec in tools] == ["sql__query"]


@pytest.mark.parametrize("name", ["a__b", "", "a_"])
def test_server_names_that_would_break_tool_names_are_refused(name: str) -> None:
    with pytest.raises(ValueError, match="must be non-empty"):
        HttpMcpUpstreams({name: "http://x"}, timeout_s=5)


# Did the call run? `ran` is what the server really did, whatever the gateway was told.

WRITE = {"path": "/sandbox/a", "content": "pay 100"}
RAN_ONCE = [("write_file", WRITE)]


async def write(url: str, timeout_s: float = 5) -> ToolResult:
    return await HttpMcpUpstreams({"fs": url}, timeout_s).call("fs", "write_file", WRITE)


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
