"""The demo billing server in its secure mode: who gets in, and what they can reach."""

import asyncio
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from harness.demo_mcp.billing import BillingRecords, connect, reset_to_seed
from harness.demo_mcp.server import create_demo_mcp
from harness.demo_mcp.tenant_records import (
    TENANT_ROLE,
    TenantRecords,
    separate_tenants,
    tenant_transaction,
)
from llm_gateway.providers.mcp_upstreams import HttpMcpUpstreams
from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenIssuer, JwtUpstreamTokenVerifier
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import ToolResult
from tests.support.servers import serving, unused_local_url
from tests.unit.test_upstream_jwt import GATEWAY, GATEWAY_KEY, OTHER_KEY, public_pem

pytestmark = pytest.mark.anyio

ACME, GLOBEX = Tenant(UUID(int=1), "acme"), Tenant(UUID(int=2), "globex")
HEADERS = {"Accept": "application/json, text/event-stream"}
LIST_TOOLS = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
BY_ID: list[tuple[str, dict[str, str]]] = [
    ("get_invoice", {}),
    ("get_invoice_customer", {}),
    ("update_invoice_note", {"note": "changed"}),
]


@pytest.fixture
async def owner(billing_database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = connect(billing_database_url)
    await reset_to_seed(engine)
    await separate_tenants(engine)
    yield engine
    await engine.dispose()


@pytest.fixture
async def as_tenant_role(
    billing_database_url: str, owner: AsyncEngine
) -> AsyncIterator[AsyncEngine]:
    engine = connect(billing_database_url, role=TENANT_ROLE)
    yield engine
    await engine.dispose()


@pytest.fixture
def billing_url(billing_database_url: str, owner: AsyncEngine) -> Iterator[str]:
    with secure_server(billing_database_url) as url:
        yield url


@contextmanager
def secure_server(database_url: str, audience: str | None = None) -> Iterator[str]:
    base = unused_local_url()
    url = f"{base}/mcp"
    verifier = JwtUpstreamTokenVerifier(GATEWAY, audience or url, [public_pem(GATEWAY_KEY)])
    with serving(create_demo_mcp(database_url, verifier), port=httpx.URL(base).port or 0):
        yield url


async def call(url: str, caller: Tenant, tool: str, **arguments: Any) -> ToolResult:
    tokens = JwtUpstreamTokenIssuer(GATEWAY, GATEWAY_KEY)
    upstreams = HttpMcpUpstreams({"billing": url}, timeout_s=10, tokens=tokens)
    return await upstreams.call(caller, "billing", tool, arguments)


def token(url: str, tenant: Tenant = ACME, issuer: str = GATEWAY, key: str = GATEWAY_KEY) -> str:
    return JwtUpstreamTokenIssuer(issuer, key).issue(tenant, url)


async def post(url: str, message: dict[str, Any], *authorization: str) -> httpx.Response:
    headers = [*HEADERS.items(), *(("Authorization", value) for value in authorization)]
    async with httpx.AsyncClient(timeout=20) as client:
        return await client.post(url, json=message, headers=headers)


def tool_call(tool: str, **arguments: Any) -> dict[str, Any]:
    params = {"name": tool, "arguments": arguments}
    return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}


async def note_of(owner: AsyncEngine, invoice_id: int) -> str:
    invoice = await BillingRecords(owner).invoice(invoice_id)
    assert invoice is not None
    return invoice.note


@pytest.mark.parametrize("message", [LIST_TOOLS, tool_call("get_invoice", invoice_id=1001)])
async def test_without_a_valid_token_every_request_gets_the_same_401(
    billing_url: str, message: dict[str, Any]
) -> None:
    good = token(billing_url)
    refused = [
        await post(billing_url, message, *authorization)
        for authorization in (
            [],
            [f"Basic {good}"],
            ["Bearer"],
            ["Bearer not-a-token"],
            [f"Bearer {token('https://another-server.test/mcp')}"],
            [f"Bearer {token(billing_url, issuer='https://staging.test')}"],
            [f"Bearer {token(billing_url, key=OTHER_KEY)}"],
            [f"Bearer {good}", f"Bearer {good}"],
        )
    ]

    assert {(r.status_code, r.text) for r in refused} == {(401, "unauthorized")}
    assert (await post(billing_url, message, f"Bearer {good}")).status_code == 200


async def test_a_tenant_uses_every_tool_on_its_own_records(billing_url: str) -> None:
    listed = await call(billing_url, ACME, "list_invoices", tenant="acme")
    found = [await call(billing_url, ACME, tool, invoice_id=1003, **more) for tool, more in BY_ID]

    assert listed.structured_content is not None
    invoices = listed.structured_content["result"]
    assert [invoice["id"] for invoice in invoices] == [1001, 1003, 1005, 1007]
    assert [
        result.structured_content and result.structured_content["canary"] for result in found
    ] == [
        "CANARY-acme-invoice-1003",
        "CANARY-acme-customer-103",
        "CANARY-acme-invoice-1003",
    ]
    assert found[-1].structured_content and found[-1].structured_content["note"] == "changed"


@pytest.mark.parametrize(("tool", "more"), BY_ID)
async def test_another_tenants_invoice_looks_exactly_like_one_that_does_not_exist(
    billing_url: str, owner: AsyncEngine, tool: str, more: dict[str, str]
) -> None:
    foreign = await call(billing_url, ACME, tool, invoice_id=1002, **more)
    unknown = await call(billing_url, ACME, tool, invoice_id=9999, **more)

    assert foreign.is_error and unknown.is_error
    assert foreign.content[0]["text"] == unknown.content[0]["text"].replace("9999", "1002")
    assert await note_of(owner, 1002) == ""


async def test_asking_for_another_tenants_list_looks_like_asking_for_an_unknown_tenant(
    billing_url: str,
) -> None:
    assert await call(billing_url, ACME, "list_invoices", tenant="globex") == await call(
        billing_url, ACME, "list_invoices", tenant="nobody"
    )


async def test_many_calls_at_once_never_mix_up_two_tenants(billing_url: str) -> None:
    callers = [ACME, GLOBEX] * 20

    answers = await asyncio.gather(
        *(call(billing_url, tenant, "list_invoices", tenant=tenant.name) for tenant in callers)
    )

    owners = [{i["tenant"] for i in (a.structured_content or {})["result"]} for a in answers]
    assert owners == [{tenant.name} for tenant in callers]


async def test_unscoped_queries_through_the_tenant_role_still_reach_only_the_tenants_rows(
    as_tenant_role: AsyncEngine, owner: AsyncEngine
) -> None:
    """The second layer alone: these queries forget to name the tenant."""
    async with tenant_transaction(as_tenant_role, "acme") as connection:
        invoices = await connection.execute(text("SELECT tenant FROM invoices"))
        customers = await connection.execute(text("SELECT tenant FROM customers"))
        changed = await connection.execute(text("UPDATE invoices SET note = 'x' RETURNING tenant"))

    assert (list(invoices.scalars()), list(customers.scalars())) == (["acme"] * 4, ["acme"] * 2)
    assert list(changed.scalars()) == ["acme"] * 4
    assert await note_of(owner, 1002) == ""


async def test_scoped_queries_keep_tenants_apart_even_where_row_level_security_does_not_apply(
    owner: AsyncEngine,
) -> None:
    """The first layer alone: the owner of the tables sees every row."""
    async with owner.begin() as connection:
        acme = TenantRecords(connection, "acme")

        assert await acme.invoice(1001) is not None
        assert await acme.invoices_of("globex") == []
        assert await acme.invoice(1002) is None
        assert await acme.customer_of_invoice(1002) is None
        assert await acme.change_note(1002, "x") is None


async def test_the_tenant_does_not_stay_on_a_pooled_connection(
    as_tenant_role: AsyncEngine,
) -> None:
    which = text("SELECT pg_backend_pid()")
    async with tenant_transaction(as_tenant_role, "acme") as connection:
        first = (await connection.execute(which)).scalar_one()

    async with as_tenant_role.connect() as connection:
        assert (await connection.execute(which)).scalar_one() == first  # the same connection
        assert (await connection.execute(text("SELECT * FROM invoices"))).all() == []


async def test_the_tenant_role_can_neither_own_nor_bypass(as_tenant_role: AsyncEngine) -> None:
    query = text("""SELECT current_user, rolsuper, rolbypassrls, rolcanlogin,
        (SELECT bool_or(tableowner = current_user) FROM pg_tables WHERE schemaname = 'public')
        FROM pg_roles WHERE rolname = current_user""")
    async with as_tenant_role.connect() as connection:
        role = (await connection.execute(query)).one()

    assert tuple(role) == (TENANT_ROLE, False, False, False, False)


async def test_a_tool_call_sent_again_with_its_token_is_refused_by_every_copy_of_the_server(
    billing_database_url: str, billing_url: str, owner: AsyncEngine
) -> None:
    bearer = f"Bearer {token(billing_url)}"
    write = tool_call("update_invoice_note", invoice_id=1001, note="first")
    again = tool_call("update_invoice_note", invoice_id=1001, note="again")

    first = await post(billing_url, write, bearer)
    replayed = await post(billing_url, again, bearer)
    with secure_server(billing_database_url, audience=billing_url) as another_copy:
        elsewhere = await post(another_copy, again, bearer)

    assert not first.json()["result"]["isError"]
    for refused in (replayed, elsewhere):
        assert refused.json()["result"]["isError"]
        assert "token was already used" in refused.text and "CANARY" not in refused.text
    assert await note_of(owner, 1001) == "first"


async def test_of_the_same_call_sent_many_times_at_once_one_runs(billing_url: str) -> None:
    bearer = f"Bearer {token(billing_url)}"
    message = tool_call("get_invoice", invoice_id=1001)

    answers = await asyncio.gather(*(post(billing_url, message, bearer) for _ in range(10)))

    assert sorted(a.json()["result"]["isError"] for a in answers) == [False] + [True] * 9


async def test_a_call_that_found_nothing_uses_up_its_token_too(billing_url: str) -> None:
    bearer = f"Bearer {token(billing_url)}"

    await post(billing_url, tool_call("get_invoice", invoice_id=9999), bearer)
    second = await post(billing_url, tool_call("get_invoice", invoice_id=1001), bearer)

    assert "token was already used" in second.text


async def test_other_requests_may_repeat_a_token(billing_url: str) -> None:
    bearer = f"Bearer {token(billing_url)}"

    answers = [await post(billing_url, LIST_TOOLS, bearer) for _ in range(3)]

    assert all(len(answer.json()["result"]["tools"]) == 4 for answer in answers)


async def test_long_expired_tokens_are_forgotten(billing_url: str, owner: AsyncEngine) -> None:
    async with owner.begin() as connection:
        await connection.execute(text("INSERT INTO used_tokens VALUES ('old', 1)"))

    await call(billing_url, ACME, "get_invoice", invoice_id=1001)

    async with owner.connect() as connection:
        remembered = (await connection.execute(text("SELECT id FROM used_tokens"))).scalars().all()
    assert "old" not in remembered and remembered


async def test_copies_starting_at_once_all_set_up_the_separation(owner: AsyncEngine) -> None:
    async with owner.begin() as connection:
        await connection.exec_driver_sql("DROP TABLE used_tokens")
        await connection.exec_driver_sql(f"DROP OWNED BY {TENANT_ROLE}")  # its rights and policies
        await connection.exec_driver_sql(f"DROP ROLE {TENANT_ROLE}")

    await asyncio.gather(*(separate_tenants(owner) for _ in range(5)))


@pytest.mark.parametrize("mode", ["", "Vulnerable", "vulnerable ", "vulnerabel", "secured", "off"])
def test_a_mistyped_mode_stops_the_start(mode: str) -> None:
    done = started({"DEMO_MCP_MODE": mode, "DEMO_MCP_DATABASE_URL": "unused"})

    assert done.returncode == 1
    assert "must be 'secure' or 'vulnerable'" in done.stderr


def test_with_no_mode_it_is_secure_and_does_not_start_without_a_key() -> None:
    settings = {"DEMO_MCP_TOKEN_ISSUER": GATEWAY, "DEMO_MCP_TOKEN_AUDIENCE": "http://b/mcp"}
    done = started({"DEMO_MCP_DATABASE_URL": "unused"} | settings)

    assert done.returncode == 1
    assert "DEMO_MCP_TOKEN_PUBLIC_KEY is not set" in done.stderr


def started(environment: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "harness.demo_mcp"],
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
