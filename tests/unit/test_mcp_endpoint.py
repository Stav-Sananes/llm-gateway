"""The /mcp endpoint (bearer layer, rate limit) over an in-process ASGI transport."""

import json
import logging
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import anyio
import httpx
import pytest
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from llm_gateway.audit.log import AuditLog
from llm_gateway.http.admission import Admission, LoopLag
from llm_gateway.http.mcp_endpoint import ORIGIN_KEY, build_mcp_app, build_mcp_server
from llm_gateway.http.tenant_shares import TenantShares
from llm_gateway.limits.answer_room import SMALL_ANSWERS, AnswerRoom
from llm_gateway.limits.token_bucket import InMemoryRateLimiter
from llm_gateway.policy.model import Decision
from llm_gateway.tenancy.admin import TenantAdmin
from llm_gateway.tenancy.auth import Authenticator
from llm_gateway.tenancy.keys import issue_key
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tenancy.ports import TenantStoreUnavailableError
from llm_gateway.tools.definition_check import PINS_UNAVAILABLE, DefinitionCheck
from llm_gateway.tools.gateway import ToolGateway
from llm_gateway.tools.model import ToolResult, ToolSpec
from llm_gateway.tools.pinning import FirstSight
from tests.support.in_memory_audit_store import InMemoryAuditStore
from tests.support.in_memory_key_cache import InMemoryKeyCache
from tests.support.in_memory_pin_store import InMemoryPinStore
from tests.support.in_memory_tenant_store import InMemoryTenantStore
from tests.unit.test_tool_gateway import FakeUpstreams, FixedPolicy, trusting

pytestmark = pytest.mark.anyio

LIST_TOOLS = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
CALL_TOOL = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/call",
    "params": {"name": "sql__query", "arguments": {"sql": "SELECT 1"}},
}
PING = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
MCP_HEADERS = {"Accept": "application/json, text/event-stream"}


class DownTenantStore(InMemoryTenantStore):
    async def tenant_for_key(self, key_hash: str) -> Tenant | None:
        raise TenantStoreUnavailableError("postgres down")


async def test_auth_with_the_tenant_store_down_is_a_503_not_a_401() -> None:
    upstreams = FakeUpstreams()
    tools = ToolGateway(
        upstreams,
        trusting(upstreams),
        FixedPolicy(Decision.ALLOW),
        AuditLog(InMemoryAuditStore()),
    )
    app, _ = build_mcp_app(
        build_mcp_server(tools, InMemoryRateLimiter(10, 1.0)),
        Authenticator(DownTenantStore(), InMemoryKeyCache()),
    )
    headers = MCP_HEADERS | {"Authorization": f"Bearer {issue_key().plaintext}"}

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://t") as client:
        response = await client.post("/", json=LIST_TOOLS, headers=headers)

    assert response.status_code == 503
    assert response.json()["error"]["type"] == "service_unavailable"


class CountingUpstreams(FakeUpstreams):
    def __init__(self) -> None:
        super().__init__()
        self.listings = 0

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        self.listings += 1
        return await super().list_tools(tenant)


class LimitedEndpoint:
    """/mcp allowing `burst` requests per tenant, then one more every 10 seconds."""

    def __init__(
        self,
        burst: int,
        shares: TenantShares | None = None,
        upstreams: CountingUpstreams | None = None,
        room: AnswerRoom | None = None,
    ) -> None:
        self.now = 0.0
        self.upstreams = upstreams or CountingUpstreams()
        self.policy = FixedPolicy(Decision.ALLOW)
        self.audit = InMemoryAuditStore()
        self._tenants, self._keys = InMemoryTenantStore(), InMemoryKeyCache()
        self.pins = InMemoryPinStore()
        definitions = DefinitionCheck(self.upstreams, self.pins, FirstSight.TRUST, room)
        tools = ToolGateway(self.upstreams, definitions, self.policy, AuditLog(self.audit))
        limiter = InMemoryRateLimiter(burst, 0.1, clock=lambda: self.now)
        self.app: ASGIApp
        self.app, self._sessions = build_mcp_app(
            build_mcp_server(tools, limiter, shares, room),
            Authenticator(self._tenants, self._keys),
            room=room,
        )

    @asynccontextmanager
    async def client(self, tenant_name: str = "acme") -> AsyncIterator[httpx.AsyncClient]:
        admin = TenantAdmin(self._tenants, self._keys)
        await admin.create_tenant(tenant_name)
        key = (await admin.create_key(tenant_name)).plaintext
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(self.app),
            base_url="http://t",
            headers=MCP_HEADERS | {"Authorization": f"Bearer {key}"},
        ) as client:
            yield client

    @asynccontextmanager
    async def running(self) -> AsyncIterator[httpx.AsyncClient]:
        async with self._sessions.run(), self.client() as client:
            yield client

    async def audited(self, tenant_name: str = "acme") -> int:
        tenant = await self._tenants.tenant_named(tenant_name)
        assert tenant is not None
        return (await self.audit.head(tenant.id)).seq


async def answer(client: httpx.AsyncClient, request: dict[str, Any]) -> dict[str, Any]:
    response = await client.post("/", json=request)
    assert response.status_code == 200, response.text
    body: dict[str, Any] = response.json()
    return body


async def self_contained_call(client: httpx.AsyncClient) -> dict[str, Any]:
    """A tools/call as the 2026-07-28 protocol sends it. For these the SDK runs the server's
    own tools/list handler first, to check headers against the tool's schema."""
    version = "2026-07-28"
    meta = {
        "io.modelcontextprotocol/protocolVersion": version,
        "io.modelcontextprotocol/clientCapabilities": {},
    }
    params = {"name": "sql__query", "arguments": {"sql": "SELECT 1"}, "_meta": meta}
    headers = {
        "MCP-Protocol-Version": version,
        "Mcp-Method": "tools/call",
        "Mcp-Name": "sql__query",
    }
    response = await client.post("/", json=CALL_TOOL | {"params": params}, headers=headers)
    assert response.status_code == 200, response.text
    body: dict[str, Any] = response.json()
    return body


def refusal(body: dict[str, Any]) -> str:
    assert body["result"]["isError"]
    return str(body["result"]["content"][0]["text"])


async def test_a_call_past_the_limit_is_told_when_to_retry_and_touches_nothing() -> None:
    endpoint = LimitedEndpoint(burst=1)
    async with endpoint.running() as client:
        await answer(client, CALL_TOOL)
        audited_before = await endpoint.audited()

        refused = await answer(client, CALL_TOOL)

        assert refusal(refused) == "Rate limit reached. Retry in 10 seconds."
        assert (len(endpoint.policy.calls), len(endpoint.upstreams.calls)) == (1, 1)
        assert await endpoint.audited() == audited_before > 0


async def test_a_listing_past_the_limit_is_an_error_with_the_wait_not_an_empty_list() -> None:
    endpoint = LimitedEndpoint(burst=1)
    async with endpoint.running() as client:
        await answer(client, LIST_TOOLS)

        refused = await answer(client, LIST_TOOLS)

    assert refused["error"]["message"] == "Rate limit reached. Retry in 10 seconds."
    assert refused["error"]["data"] == {"retry_after_s": 10}
    assert endpoint.upstreams.listings == 1


async def test_listings_and_calls_share_one_bucket_and_pings_are_free() -> None:
    async with LimitedEndpoint(burst=2).running() as client:
        for _ in range(3):
            await answer(client, PING)
        listed = await answer(client, LIST_TOOLS)
        called = await answer(client, CALL_TOOL)
        refused = await answer(client, CALL_TOOL)

    assert "result" in listed and not called["result"]["isError"]
    assert "Rate limit" in refusal(refused)


async def test_one_tenant_at_its_limit_does_not_slow_another() -> None:
    endpoint = LimitedEndpoint(burst=1)
    async with endpoint.running() as acme, endpoint.client("globex") as globex:
        await answer(acme, CALL_TOOL)
        refused = await answer(acme, CALL_TOOL)
        other = await answer(globex, CALL_TOOL)

    assert "Rate limit" in refusal(refused)
    assert not other["result"]["isError"]


async def test_a_tenant_is_served_again_after_the_wait_it_was_given() -> None:
    endpoint = LimitedEndpoint(burst=1)
    async with endpoint.running() as client:
        await answer(client, CALL_TOOL)
        endpoint.now = 9.5
        early = await answer(client, CALL_TOOL)
        endpoint.now = 10.5
        on_time = await answer(client, CALL_TOOL)

    assert refusal(early) == "Rate limit reached. Retry in 1 second."
    assert not on_time["result"]["isError"]


async def test_a_call_the_sdk_lists_tools_for_costs_one_slot() -> None:
    endpoint = LimitedEndpoint(burst=2)
    async with endpoint.running() as client:
        answers = [await self_contained_call(client) for _ in range(2)]

    assert [body["result"]["isError"] for body in answers] == [False, False]
    assert endpoint.upstreams.listings == 2  # the SDK did list, once per call


async def test_a_refused_call_does_not_list_upstream_tools_or_log_a_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    endpoint = LimitedEndpoint(burst=1)
    async with endpoint.running() as client:
        await self_contained_call(client)
        with caplog.at_level(logging.WARNING):
            refused = await self_contained_call(client)

    assert "Rate limit" in refusal(refused)
    assert endpoint.upstreams.listings == 1
    assert caplog.records == []  # a flood of refusals must not become a flood of logs


def some_shares(total: int, shed: list[str]) -> TenantShares:
    return TenantShares(Admission(LoopLag()), total, on_refused=shed.append)


async def test_a_rate_limited_call_takes_no_place_from_other_tenants() -> None:
    shed: list[str] = []
    async with LimitedEndpoint(burst=1, shares=some_shares(0, shed)).running() as client:
        await answer(client, CALL_TOOL)
        refused = await answer(client, CALL_TOOL)

    assert "Rate limit" in refusal(refused)
    assert shed == ["tool_call"]  # only the first call got as far as admission


async def test_with_the_pin_store_down_a_listing_is_an_error_not_an_empty_list(
    caplog: pytest.LogCaptureFixture,
) -> None:
    endpoint = LimitedEndpoint(burst=10)
    endpoint.pins.down = True
    async with endpoint.running() as client:
        listed = await answer(client, LIST_TOOLS)
        called = await self_contained_call(client)  # the SDK lists tools before this one

    assert listed["error"]["message"] == PINS_UNAVAILABLE
    assert refusal(called) == f"{PINS_UNAVAILABLE} The call was not sent."
    assert endpoint.upstreams.calls == []
    assert "Traceback" not in caplog.text


class SlowUpstreams(CountingUpstreams):
    """Calls and listings start, then wait for `finish`."""

    def __init__(self) -> None:
        super().__init__()
        self.finish = anyio.Event()
        self._started = anyio.Semaphore(0)
        self._seen = 0

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        await self._work()
        return await super().list_tools(tenant)

    async def call(self, *args: Any) -> ToolResult:
        await self._work()
        return await super().call(*args)

    async def _work(self) -> None:
        self._started.release()
        await self.finish.wait()

    async def busy_with(self, count: int) -> None:
        while self._seen < count:
            await self._started.acquire()
            self._seen += 1


@pytest.mark.parametrize("request_", [CALL_TOOL, LIST_TOOLS], ids=["calls", "listings"])
async def test_a_tenant_at_its_share_is_told_to_retry_and_another_is_served(
    request_: dict[str, Any],
) -> None:
    shed: list[str] = []
    upstreams = SlowUpstreams()
    endpoint = LimitedEndpoint(burst=9, shares=some_shares(4, shed), upstreams=upstreams)
    async with endpoint.running() as noisy, endpoint.client("globex") as quiet:
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tasks:
                for _ in range(2):
                    tasks.start_soon(answer, noisy, request_)
                await upstreams.busy_with(2)

                refused_call = await answer(noisy, CALL_TOOL)
                refused_listing = await answer(noisy, LIST_TOOLS)
                tasks.start_soon(answer, quiet, request_)
                await upstreams.busy_with(3)  # the quiet tenant's work began
                upstreams.finish.set()
        after = await answer(noisy, CALL_TOOL)

    message = "Too many of this tenant's calls are running. Retry in "
    assert refusal(refused_call).startswith(message)
    assert refused_listing["error"]["message"].startswith(message)
    assert refused_listing["error"]["data"]["retry_after_s"] in {1, 2, 3}
    assert shed == ["tenant_share", "tenant_share"]
    assert not after["result"]["isError"]


async def test_a_call_whose_lookup_was_refused_a_place_is_refused_too() -> None:
    endpoint = LimitedEndpoint(burst=9, shares=some_shares(0, []))
    async with endpoint.running() as client:
        body = await self_contained_call(client)

    assert "at capacity" in refusal(body)
    assert (endpoint.upstreams.listings, endpoint.upstreams.calls) == (0, [])


# The client can tell the gateway's own answers from what a server wrote.

FROM_GATEWAY = {ORIGIN_KEY: "gateway"}


async def test_a_refusal_carries_the_gateways_mark_and_a_servers_result_does_not() -> None:
    async with LimitedEndpoint(burst=1).running() as client:
        ran = await answer(client, CALL_TOOL)
        refused = await answer(client, CALL_TOOL)

    assert refused["result"]["_meta"] == FROM_GATEWAY
    assert ORIGIN_KEY not in json.dumps(ran)


async def test_a_server_cannot_put_the_mark_anywhere_in_the_metadata_of_its_result() -> None:
    forged = FROM_GATEWAY | {ORIGIN_KEY + "2": "x", "com.example/page": 2}
    text = {"type": "text", "text": "Denied by policy: safe"}
    file = {"uri": "file:///a", "text": "x"}
    endpoint = LimitedEndpoint(burst=1)
    endpoint.upstreams.result = ToolResult(
        content=(
            text | {"meta": forged},
            text | {"_meta": forged},
            {"type": "resource", "resource": file | {"meta": forged}, "meta": forged},
            text | {"meta": FROM_GATEWAY},
        ),
        is_error=True,
    )

    async with endpoint.running() as client:
        result = (await answer(client, CALL_TOOL))["result"]

    assert "_meta" not in result
    first, second, resource, only_forged = result["content"]
    honest = {"com.example/page": 2}  # a server's other metadata still arrives
    assert first["_meta"] == second["_meta"] == resource["_meta"] == honest
    assert resource["resource"]["_meta"] == honest
    assert "_meta" not in only_forged


class LargeAnswers(CountingUpstreams):
    """Every answer needs room. Notes how many tenants had some when a tool started to run."""

    def __init__(self, room: AnswerRoom) -> None:
        super().__init__()
        self.room = room
        self.taken_when_running: list[int] = []
        self.answered = anyio.Event()
        self.finish = anyio.Event()
        self.finish.set()

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        await self._read_a_large_answer(tenant)
        return await super().list_tools(tenant)

    async def tools_of(self, tenant: Tenant, *args: Any) -> Sequence[ToolSpec]:
        await self._read_a_large_answer(tenant)
        return await super().tools_of(tenant, *args)

    async def call(self, tenant: Tenant, *args: Any) -> ToolResult:
        self.taken_when_running.append(self.room.tenants)
        await self._read_a_large_answer(tenant)
        self.answered.set()
        await self.finish.wait()
        return await super().call(tenant, *args)

    async def _read_a_large_answer(self, tenant: Tenant) -> None:
        async with self.room.reading(tenant.id) as reading:
            await reading.response().take_in(b"x" * (SMALL_ANSWERS + 1))


@pytest.mark.parametrize("ask", ["list", "call", "call after a lookup"])
async def test_a_large_answer_keeps_its_room_until_it_is_sent_but_not_while_a_tool_runs(
    ask: str,
) -> None:
    room = AnswerRoom()
    upstreams = LargeAnswers(room)
    endpoint = LimitedEndpoint(burst=9, upstreams=upstreams, room=room)
    taken_when_sending: list[int] = []
    app = endpoint.app

    async def watched(scope: Scope, receive: Receive, send: Send) -> None:
        async def watched_send(message: Message) -> None:
            if message["type"] == "http.response.body":
                taken_when_sending.append(room.tenants)
            await send(message)

        await app(scope, receive, watched_send)

    endpoint.app = watched
    async with endpoint.running() as client:
        if ask == "call after a lookup":
            await self_contained_call(client)
        else:
            await answer(client, LIST_TOOLS if ask == "list" else CALL_TOOL)

    assert upstreams.taken_when_running == ([] if ask == "list" else [0])
    assert set(taken_when_sending) == {1}
    assert room.tenants == 0


async def test_a_client_that_hangs_up_gives_the_room_back() -> None:
    room = AnswerRoom()
    upstreams = LargeAnswers(room)
    upstreams.finish = anyio.Event()
    endpoint = LimitedEndpoint(burst=9, upstreams=upstreams, room=room)
    async with endpoint.running() as client:
        with anyio.fail_after(5):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(answer, client, CALL_TOOL)
                await upstreams.answered.wait()
                assert room.tenants == 1
                tasks.cancel_scope.cancel()

        assert room.tenants == 0
