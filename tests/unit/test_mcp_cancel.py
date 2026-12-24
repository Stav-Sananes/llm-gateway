"""`notifications/cancelled` on /mcp: which held call it reaches, and what a useless one costs."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import anyio
import httpx
import pytest

from llm_gateway.approvals.hold import ApprovalHold, HoldSettings
from llm_gateway.audit.log import AuditLog
from llm_gateway.http.mcp_cancel import SESSION_HEADER, CancelNotices
from llm_gateway.http.mcp_endpoint import build_mcp_app, build_mcp_server
from llm_gateway.limits.token_bucket import InMemoryRateLimiter
from llm_gateway.policy.model import Decision
from llm_gateway.tenancy.admin import TenantAdmin
from llm_gateway.tenancy.auth import Authenticator
from llm_gateway.tools.gateway import ToolGateway
from tests.support.approvals import InMemoryApprovalStore
from tests.support.in_memory_audit_store import InMemoryAuditStore
from tests.support.in_memory_key_cache import InMemoryKeyCache
from tests.support.in_memory_tenant_store import InMemoryTenantStore
from tests.unit.test_tool_gateway import FakeUpstreams, FixedPolicy, trusting

pytestmark = pytest.mark.anyio

INITIALIZE = {
    "jsonrpc": "2.0",
    "id": 0,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "agent", "version": "1"},
    },
}


def cancelled(request_id: object) -> dict[str, Any]:
    params = {"requestId": request_id, "reason": "timed out"}
    return {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": params}


class HoldingEndpoint:
    """/mcp whose policy holds every call, with `burst` requests per tenant and no refill."""

    def __init__(self, burst: int = 100) -> None:
        self.approvals = InMemoryApprovalStore()
        self.upstreams = FakeUpstreams()
        self._tenants, self._keys = InMemoryTenantStore(), InMemoryKeyCache()
        hold = ApprovalHold(self.approvals, HoldSettings(timeout_s=0.3, poll_s=0.001))
        policy = FixedPolicy(Decision.REQUIRE_APPROVAL)
        tools = ToolGateway(
            self.upstreams, trusting(self.upstreams), policy, AuditLog(InMemoryAuditStore()),
            hold=hold,
        )  # fmt: skip
        limiter = InMemoryRateLimiter(burst, 0.001, clock=lambda: 0.0)
        self._app, self._sessions = build_mcp_app(
            build_mcp_server(tools, limiter),
            Authenticator(self._tenants, self._keys),
            CancelNotices(hold, limiter),
        )

    @asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        async with self._sessions.run():
            yield

    @asynccontextmanager
    async def client(self, tenant: str = "acme") -> AsyncIterator[httpx.AsyncClient]:
        """A client that has done the handshake, so it has a session id of its own."""
        admin = TenantAdmin(self._tenants, self._keys)
        if await self._tenants.tenant_named(tenant) is None:
            await admin.create_tenant(tenant)
        key = (await admin.create_key(tenant)).plaintext
        headers = {
            "Accept": "application/json, text/event-stream",
            "Authorization": f"Bearer {key}",
        }
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(self._app), base_url="http://t", headers=headers
        ) as client:
            answered = await client.post("/", json=INITIALIZE)
            client.headers[SESSION_HEADER] = answered.headers[SESSION_HEADER]
            yield client


async def outcome_of_a_held_call(
    endpoint: HoldingEndpoint,
    client: httpx.AsyncClient,
    canceller: httpx.AsyncClient,
    request_id: object = 7,
) -> tuple[str, httpx.Response]:
    """The status `client`'s call 7 ends with when `canceller` cancels `request_id`."""
    params = {"name": "fs__move_file", "arguments": {}}
    call = {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": params}
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(lambda: client.post("/", json=call))
        await endpoint.approvals.held.wait()
        response = await canceller.post("/", json=cancelled(request_id))
    (approval,) = endpoint.approvals.approvals.values()
    assert endpoint.upstreams.calls == []
    return approval.status.value, response


async def test_a_cancel_from_the_calls_own_client_abandons_it() -> None:
    endpoint = HoldingEndpoint()
    async with endpoint.running(), endpoint.client() as client:
        status, response = await outcome_of_a_held_call(endpoint, client, client)

    assert (status, response.status_code) == ("abandoned", 202)


async def test_the_same_request_id_from_another_client_or_tenant_cancels_nothing() -> None:
    for tenant in ("acme", "globex"):
        endpoint = HoldingEndpoint()
        async with (
            endpoint.running(),
            endpoint.client() as client,
            endpoint.client(tenant) as other,
        ):
            if tenant == "globex":  # it even knows the session id
                other.headers[SESSION_HEADER] = client.headers[SESSION_HEADER]
            status, response = await outcome_of_a_held_call(endpoint, client, other)

        assert (status, response.status_code) == ("expired", 202)


async def test_a_cancel_without_a_session_is_not_certain_so_it_cancels_nothing() -> None:
    endpoint = HoldingEndpoint()
    async with endpoint.running(), endpoint.client() as client, endpoint.client() as other:
        del client.headers[SESSION_HEADER], other.headers[SESSION_HEADER]
        status, _ = await outcome_of_a_held_call(endpoint, client, other)

    assert status == "expired"


@pytest.mark.parametrize("request_id", [None, True, 7.5, [7], {"id": 7}])
async def test_a_malformed_cancel_costs_neither_a_write_nor_a_slot(request_id: object) -> None:
    endpoint = HoldingEndpoint(burst=1)
    async with endpoint.running(), endpoint.client() as client:
        for _ in range(3):
            assert (await client.post("/", json=cancelled(request_id))).status_code < 500

    assert endpoint.approvals.cancelled == {}


async def test_cancels_share_the_tenants_rate_limit_so_a_flood_writes_little() -> None:
    endpoint = HoldingEndpoint(burst=2)
    async with endpoint.running(), endpoint.client() as client:
        answers = [await client.post("/", json=cancelled(f"unknown-{n}")) for n in range(5)]

    assert [a.status_code for a in answers] == [202, 202, 429, 429, 429]
    assert int(answers[-1].headers["Retry-After"]) > 0
    assert len(endpoint.approvals.cancelled) == 2


async def test_a_cancel_that_could_not_be_stored_is_not_acknowledged() -> None:
    endpoint = HoldingEndpoint()
    async with endpoint.running(), endpoint.client() as client:
        endpoint.approvals.down = True
        response = await client.post("/", json=cancelled(7))

    assert response.status_code == 503
