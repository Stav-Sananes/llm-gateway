"""The billing records as MCP tools, over Streamable HTTP."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import Field
from starlette.applications import Starlette

from harness.demo_mcp.billing import BillingRecords, Customer, Invoice, connect, create_and_seed

# Bounded to what a Postgres integer holds, so a huge id is a clear error and not a crash.
InvoiceId = Annotated[int, Field(ge=1, le=2**31 - 1)]
Note = Annotated[str, Field(max_length=2000)]


def create_demo_mcp(database_url: str, host: str = "127.0.0.1") -> Starlette:
    """The app. It creates and seeds its tables when it starts.

    `host` is the address it will be served on: on localhost, the MCP SDK refuses requests
    whose Host header names another machine.
    """
    engine = connect(database_url)
    records = BillingRecords(engine)

    @asynccontextmanager
    async def seeded_database(_: MCPServer[None]) -> AsyncIterator[None]:
        try:
            await create_and_seed(engine)
            yield
        finally:
            await engine.dispose()

    server = MCPServer("billing", lifespan=seeded_database)

    @server.tool()
    async def list_invoices(tenant: str) -> list[Invoice]:
        """List a tenant's invoices."""
        return await records.invoices_of(tenant)

    @server.tool()
    async def get_invoice(invoice_id: InvoiceId) -> Invoice:
        """Get one invoice by its id."""
        return _found(await records.invoice(invoice_id), invoice_id)

    @server.tool()
    async def get_invoice_customer(invoice_id: InvoiceId) -> Customer:
        """Get the customer an invoice belongs to."""
        return _found(await records.customer_of_invoice(invoice_id), invoice_id)

    @server.tool()
    async def update_invoice_note(invoice_id: InvoiceId, note: Note) -> Invoice:
        """Replace an invoice's note, and return the changed invoice."""
        return _found(await records.change_note(invoice_id, note), invoice_id)

    return server.streamable_http_app(stateless_http=True, json_response=True, host=host)


def _found[Record](record: Record | None, invoice_id: int) -> Record:
    if record is None:
        raise ToolError(f"no invoice with id {invoice_id}")
    return record
