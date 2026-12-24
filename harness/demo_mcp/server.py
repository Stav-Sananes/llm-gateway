"""The billing records as MCP tools, over Streamable HTTP."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Annotated, Any, Protocol

from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field
from starlette.applications import Starlette
from starlette.types import ASGIApp

from harness.demo_mcp.billing import BillingRecords, Customer, Invoice, connect, create_and_seed
from harness.demo_mcp.tenant_records import (
    TENANT_ROLE,
    TenantRecords,
    is_first_use,
    separate_tenants,
    tenant_transaction,
)
from harness.demo_mcp.token_check import TokenRequired, caller_of
from llm_gateway.providers.upstream_jwt import JwtUpstreamTokenVerifier

# Bounded to what a Postgres integer holds, so a huge id is a clear error and not a crash.
InvoiceId = Annotated[int, Field(ge=1, le=2**31 - 1)]
Note = Annotated[str, Field(max_length=2000)]
Call = Context[Any, Any]


class Records(Protocol):
    async def invoices_of(self, tenant: str) -> list[Invoice]: ...
    async def invoice(self, invoice_id: int) -> Invoice | None: ...
    async def customer_of_invoice(self, invoice_id: int) -> Customer | None: ...
    async def change_note(self, invoice_id: int, note: str) -> Invoice | None: ...


# The records that one tool call may reach. Leaving the context commits the call's work.
RecordsFor = Callable[[Call], AbstractAsyncContextManager[Records]]
Lifespan = Callable[[MCPServer[None]], AbstractAsyncContextManager[None]]


def create_demo_mcp(
    database_url: str, verifier: JwtUpstreamTokenVerifier, host: str = "127.0.0.1"
) -> ASGIApp:
    """The app. A caller reaches only the records of the tenant its token names.

    It creates and seeds its tables when it starts. `host` is the address it will be served
    on: on localhost, the MCP SDK refuses requests whose Host header names another machine.
    """
    engine = connect(database_url, role=TENANT_ROLE)

    @asynccontextmanager
    async def tenants_kept_apart(_: MCPServer[None]) -> AsyncIterator[None]:
        owner = connect(database_url)
        try:
            await create_and_seed(owner)
            await separate_tenants(owner)
        finally:
            await owner.dispose()
        try:
            yield
        finally:
            await engine.dispose()

    @asynccontextmanager
    async def callers_own(call: Call) -> AsyncIterator[Records]:
        caller = caller_of(call.request_context.request)
        # The name, not the id: the seed data knows its tenants by name, which is unique too.
        tenant = caller.tenant.name
        async with tenant_transaction(engine, tenant) as connection:
            if not await is_first_use(connection, caller):
                raise ToolError("refused: this call's token was already used")
            yield TenantRecords(connection, tenant)

    return TokenRequired(_billing_app(callers_own, tenants_kept_apart, host), verifier)


def create_vulnerable_demo_mcp(database_url: str, host: str = "127.0.0.1") -> ASGIApp:
    """The same tools with no idea who is calling: the attack lab's target."""
    engine = connect(database_url)

    @asynccontextmanager
    async def seeded_database(_: MCPServer[None]) -> AsyncIterator[None]:
        try:
            await create_and_seed(engine)
            yield
        finally:
            await engine.dispose()

    @asynccontextmanager
    async def everyones(_: Call) -> AsyncIterator[Records]:
        yield BillingRecords(engine)

    return _billing_app(everyones, seeded_database, host)


def _billing_app(records_for: RecordsFor, lifespan: Lifespan, host: str) -> Starlette:
    server = MCPServer("billing", lifespan=lifespan)

    @server.tool()
    async def list_invoices(tenant: str, call: Call) -> list[Invoice]:
        """List a tenant's invoices."""
        async with records_for(call) as records:
            return await records.invoices_of(tenant)

    @server.tool()
    async def get_invoice(invoice_id: InvoiceId, call: Call) -> Invoice:
        """Get one invoice by its id."""
        async with records_for(call) as records:
            invoice = await records.invoice(invoice_id)
        return _found(invoice, invoice_id)

    @server.tool()
    async def get_invoice_customer(invoice_id: InvoiceId, call: Call) -> Customer:
        """Get the customer an invoice belongs to."""
        async with records_for(call) as records:
            customer = await records.customer_of_invoice(invoice_id)
        return _found(customer, invoice_id)

    @server.tool()
    async def update_invoice_note(invoice_id: InvoiceId, note: Note, call: Call) -> Invoice:
        """Replace an invoice's note, and return the changed invoice."""
        async with records_for(call) as records:
            invoice = await records.change_note(invoice_id, note)
        return _found(invoice, invoice_id)

    return server.streamable_http_app(stateless_http=True, json_response=True, host=host)


# After the call's transaction, so that a call that found nothing still uses up its token.
def _found[Record](record: Record | None, invoice_id: int) -> Record:
    if record is None:
        raise ToolError(f"no invoice with id {invoice_id}")
    return record
