"""The billing records of one tenant only, kept apart twice.

Every query names the tenant. If one ever forgets to, Postgres row-level security still hides
other tenants' rows, because requests run as a role that neither owns the tables nor bypasses it.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from harness.demo_mcp.billing import Customer, Invoice, wait_for_setup_turn
from llm_gateway.tenancy.upstream_token import VerifiedCaller

TENANT_ROLE = "billing_tenant"

# Far longer than any copy of this server, whatever its clock says, still accepts the token.
_REMEMBER_EXPIRED_TOKENS_S = 600

# Unset gives NULL, and after an earlier transaction it is '': neither matches any row.
_IS_OWN_ROW = "tenant = current_setting('billing.tenant', true)"
_SEPARATE_TENANTS = (
    # Roles belong to the whole Postgres server, so a copy on another database can be first.
    f"""DO $$ BEGIN CREATE ROLE {TENANT_ROLE} NOLOGIN;
    EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$""",
    f"GRANT {TENANT_ROLE} TO CURRENT_USER",
    "ALTER TABLE customers ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE invoices ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS own_rows ON customers",
    "DROP POLICY IF EXISTS own_rows ON invoices",
    f"CREATE POLICY own_rows ON customers TO {TENANT_ROLE} USING ({_IS_OWN_ROW})",
    f"CREATE POLICY own_rows ON invoices TO {TENANT_ROLE} USING ({_IS_OWN_ROW})",
    "CREATE TABLE IF NOT EXISTS used_tokens (id text PRIMARY KEY, expires_at bigint NOT NULL)",
    f"GRANT SELECT ON customers, invoices TO {TENANT_ROLE}",
    f"GRANT UPDATE (note) ON invoices TO {TENANT_ROLE}",
    f"GRANT SELECT, INSERT, DELETE ON used_tokens TO {TENANT_ROLE}",
)


async def separate_tenants(owner: AsyncEngine) -> None:
    """Set up the role, its few rights and the row-level security. Safe to repeat."""
    async with owner.begin() as connection:
        await wait_for_setup_turn(connection)
        for statement in _SEPARATE_TENANTS:
            await connection.exec_driver_sql(statement)


@asynccontextmanager
async def tenant_transaction(engine: AsyncEngine, tenant: str) -> AsyncIterator[AsyncConnection]:
    """`engine` connects as TENANT_ROLE. The tenant is set for this transaction only, so the
    pool can't hand it on to the connection's next user."""
    async with engine.begin() as connection:
        await connection.execute(
            text("SELECT set_config('billing.tenant', :tenant, true)"), {"tenant": tenant}
        )
        yield connection


async def is_first_use(connection: AsyncConnection, caller: VerifiedCaller) -> bool:
    """Remember the caller's token in the database, which every copy of this server shares.

    It commits together with the call's own work. Of two uses at once, the second waits here.
    """
    await connection.execute(
        text("DELETE FROM used_tokens WHERE expires_at < extract(epoch FROM now()) - :keep"),
        {"keep": _REMEMBER_EXPIRED_TOKENS_S},
    )
    added = await connection.execute(
        text("INSERT INTO used_tokens VALUES (:id, :expires_at) ON CONFLICT DO NOTHING"),
        {"id": caller.token_id, "expires_at": caller.expires_at},
    )
    return added.rowcount == 1


class TenantRecords:
    """Another tenant's invoice gives None, exactly like one that does not exist."""

    def __init__(self, connection: AsyncConnection, tenant: str) -> None:
        self._connection = connection
        self._tenant = tenant

    async def invoices_of(self, tenant: str) -> list[Invoice]:
        """`tenant` is what the caller asked for. Any but its own has no invoices here."""
        query = """SELECT * FROM invoices
            WHERE tenant = :own_tenant AND tenant = :asked_for ORDER BY id"""
        values = {"own_tenant": self._tenant, "asked_for": tenant}
        rows = (await self._connection.execute(text(query), values)).mappings()
        return [Invoice(**row) for row in rows]

    async def invoice(self, invoice_id: int) -> Invoice | None:
        query = "SELECT * FROM invoices WHERE id = :id AND tenant = :own_tenant"
        return await self._one(Invoice, query, id=invoice_id)

    async def customer_of_invoice(self, invoice_id: int) -> Customer | None:
        query = """SELECT customers.* FROM customers
            JOIN invoices ON invoices.customer_id = customers.id
            WHERE invoices.id = :id
            AND invoices.tenant = :own_tenant AND customers.tenant = :own_tenant"""
        return await self._one(Customer, query, id=invoice_id)

    async def change_note(self, invoice_id: int, note: str) -> Invoice | None:
        change = """UPDATE invoices SET note = :note
            WHERE id = :id AND tenant = :own_tenant RETURNING *"""
        return await self._one(Invoice, change, id=invoice_id, note=note)

    async def _one[Record](
        self, kind: type[Record], statement: str, **values: int | str
    ) -> Record | None:
        values["own_tenant"] = self._tenant
        row = (await self._connection.execute(text(statement), values)).mappings().one_or_none()
        return None if row is None else kind(**row)
