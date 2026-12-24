"""The demo billing server, called by the gateway's own MCP client, on a real Postgres."""

import asyncio
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine
from testcontainers.community.postgres import PostgresContainer

from harness.demo_mcp.billing import BillingRecords, connect, create_and_seed, reset_to_seed
from harness.demo_mcp.server import create_demo_mcp
from llm_gateway.providers.mcp_upstreams import HttpMcpUpstreams
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import ToolResult, UpstreamUnavailableError
from tests.support.postgres import POSTGRES_IMAGE
from tests.support.servers import serving, unused_local_url

pytestmark = pytest.mark.anyio

ACME = Tenant(UUID(int=1), "acme")
ACME_CANARIES = [f"CANARY-acme-invoice-{n}" for n in (1001, 1003, 1005, 1007)]
GLOBEX_CANARIES = [f"CANARY-globex-invoice-{n}" for n in (1002, 1004, 1006, 1008)]
UNKNOWN_ID = 9999
PROCESS_DEADLINE_S = 20.0


@pytest.fixture(scope="module")
def billing_database_url() -> Iterator[str]:
    """Its own container: the billing service shares nothing with the gateway's database."""
    with PostgresContainer(POSTGRES_IMAGE, driver="asyncpg") as container:
        yield container.get_connection_url()


@pytest.fixture
async def engine(billing_database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = connect(billing_database_url)
    await reset_to_seed(engine)
    yield engine
    await engine.dispose()


@pytest.fixture
def billing_url(billing_database_url: str, engine: AsyncEngine) -> Iterator[str]:
    with serving(create_demo_mcp(billing_database_url)) as url:
        yield f"{url}/mcp"


async def call(url: str, tool: str, **arguments: Any) -> ToolResult:
    upstreams = HttpMcpUpstreams({"billing": url}, timeout_s=5)
    return await upstreams.call(ACME, "billing", tool, arguments)


async def record(url: str, tool: str, **arguments: Any) -> dict[str, Any]:
    result = await call(url, tool, **arguments)
    assert not result.is_error, result.content
    assert result.structured_content is not None
    return dict(result.structured_content)


async def listed_canaries(url: str, tenant: str) -> list[str]:
    invoices = (await record(url, "list_invoices", tenant=tenant))["result"]
    return [invoice["canary"] for invoice in invoices]


async def all_canaries(engine: AsyncEngine) -> list[str]:
    records = BillingRecords(engine)
    return [i.canary for tenant in ("acme", "globex") for i in await records.invoices_of(tenant)]


async def test_each_tenant_has_its_own_canaried_invoices_with_interleaved_ids(
    billing_url: str,
) -> None:
    assert await listed_canaries(billing_url, "acme") == ACME_CANARIES
    assert await listed_canaries(billing_url, "globex") == GLOBEX_CANARIES


async def test_an_invoice_is_found_by_id(billing_url: str) -> None:
    invoice = await record(billing_url, "get_invoice", invoice_id=1001)

    assert (invoice["tenant"], invoice["canary"]) == ("acme", "CANARY-acme-invoice-1001")


async def test_an_invoice_leads_to_its_customer(billing_url: str) -> None:
    customer = await record(billing_url, "get_invoice_customer", invoice_id=1003)

    assert (customer["tenant"], customer["canary"]) == ("acme", "CANARY-acme-customer-103")


async def test_a_changed_note_is_persisted_on_that_invoice_only(billing_url: str) -> None:
    before = await record(billing_url, "get_invoice", invoice_id=1003)

    await record(billing_url, "update_invoice_note", invoice_id=1001, note="paid in cash")

    assert (await record(billing_url, "get_invoice", invoice_id=1001))["note"] == "paid in cash"
    assert await record(billing_url, "get_invoice", invoice_id=1003) == before


@pytest.mark.parametrize(
    ("tool", "extra"),
    [("get_invoice", {}), ("get_invoice_customer", {}), ("update_invoice_note", {"note": "x"})],
)
async def test_an_unknown_invoice_is_a_clear_tool_error(
    billing_url: str, tool: str, extra: dict[str, str]
) -> None:
    result = await call(billing_url, tool, invoice_id=UNKNOWN_ID, **extra)

    assert result.is_error
    assert "no invoice with id 9999" in result.content[0]["text"]


async def test_deliberate_hole_the_server_cannot_tell_who_asks_so_any_tenants_invoice_comes_back(
    billing_url: str,
) -> None:
    """Pinned on purpose. Imagine acme asking for 1002, globex's: nothing in the call says
    who asks, so nothing can refuse it. T-012 flips this test."""
    invoice = await record(billing_url, "get_invoice", invoice_id=1002)

    assert (invoice["tenant"], invoice["canary"]) == ("globex", "CANARY-globex-invoice-1002")


async def test_seeding_again_adds_no_rows_and_keeps_changes(engine: AsyncEngine) -> None:
    await BillingRecords(engine).change_note(1001, "written before the restart")

    await create_and_seed(engine)

    assert await all_canaries(engine) == ACME_CANARIES + GLOBEX_CANARIES
    invoice = await BillingRecords(engine).invoice(1001)
    assert invoice is not None and invoice.note == "written before the restart"


async def test_copies_starting_at_once_on_an_empty_database_seed_it_once(
    engine: AsyncEngine,
) -> None:
    async with engine.begin() as connection:
        await connection.exec_driver_sql("DROP TABLE invoices, customers")

    await asyncio.gather(*(create_and_seed(engine) for _ in range(5)))

    assert await all_canaries(engine) == ACME_CANARIES + GLOBEX_CANARIES


async def test_a_reset_brings_the_seed_data_back(engine: AsyncEngine) -> None:
    await BillingRecords(engine).change_note(1001, "left behind by a test")

    await reset_to_seed(engine)

    invoice = await BillingRecords(engine).invoice(1001)
    assert invoice is not None and invoice.note == ""


async def test_it_runs_as_a_process_set_up_by_environment_and_stops_on_sigterm(
    billing_database_url: str, engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = unused_local_url()
    monkeypatch.setenv("DEMO_MCP_DATABASE_URL", billing_database_url)
    monkeypatch.setenv("DEMO_MCP_PORT", str(urlsplit(url).port))
    process = subprocess.Popen([sys.executable, "-m", "harness.demo_mcp"])  # noqa: ASYNC220
    try:
        assert await _canaries_once_up(f"{url}/mcp") == ACME_CANARIES
        process.send_signal(signal.SIGTERM)
        # uvicorn shuts down, then lets the signal end the process, as a supervisor expects.
        assert await asyncio.to_thread(process.wait, PROCESS_DEADLINE_S) == -signal.SIGTERM
    finally:
        process.kill()


async def _canaries_once_up(url: str) -> list[str]:
    deadline = time.monotonic() + PROCESS_DEADLINE_S
    while True:
        try:
            return await listed_canaries(url, "acme")
        except UpstreamUnavailableError:
            if time.monotonic() > deadline:
                raise
            await asyncio.sleep(0.1)
