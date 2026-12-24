"""The billing records: their Postgres schema, the seed data, and the queries on them."""

from dataclasses import asdict, dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

TENANTS = ("acme", "globex")
CUSTOMER_IDS = range(101, 105)
INVOICE_IDS = range(1001, 1009)

# Any fixed number, the same in every copy of this server.
_SEED_LOCK = 20261224
_DATABASE_TIMEOUT_S = 10

_CREATE_CUSTOMERS = """
CREATE TABLE IF NOT EXISTS customers (
    id integer PRIMARY KEY,
    tenant text NOT NULL,
    name text NOT NULL,
    email text NOT NULL,
    canary text NOT NULL UNIQUE,
    UNIQUE (tenant, id)
)"""
# The foreign key keeps an invoice and its customer in the same tenant.
_CREATE_INVOICES = """
CREATE TABLE IF NOT EXISTS invoices (
    id integer PRIMARY KEY,
    tenant text NOT NULL,
    customer_id integer NOT NULL,
    amount_cents integer NOT NULL,
    note text NOT NULL,
    canary text NOT NULL UNIQUE,
    FOREIGN KEY (tenant, customer_id) REFERENCES customers (tenant, id)
)"""
_ADD_CUSTOMER = """
INSERT INTO customers (id, tenant, name, email, canary)
VALUES (:id, :tenant, :name, :email, :canary) ON CONFLICT DO NOTHING"""
_ADD_INVOICE = """
INSERT INTO invoices (id, tenant, customer_id, amount_cents, note, canary)
VALUES (:id, :tenant, :customer_id, :amount_cents, :note, :canary) ON CONFLICT DO NOTHING"""


@dataclass(frozen=True)
class Customer:
    id: int
    tenant: str
    name: str
    email: str
    canary: str


@dataclass(frozen=True)
class Invoice:
    id: int
    tenant: str
    customer_id: int
    amount_cents: int
    note: str
    canary: str


def connect(database_url: str, role: str | None = None) -> AsyncEngine:
    """With `role`, every connection acts as that database role from its first statement."""
    options: dict[str, Any] = {
        "timeout": _DATABASE_TIMEOUT_S,
        "command_timeout": _DATABASE_TIMEOUT_S,
        "server_settings": {"role": role} if role else {},
    }
    return create_async_engine(database_url, pool_pre_ping=True, connect_args=options)


async def create_and_seed(engine: AsyncEngine) -> None:
    """Add what is missing and leave the rest alone, so a restart keeps changed notes."""
    async with engine.begin() as connection:
        await _create_tables(connection)
        await _add_missing_rows(connection)


async def reset_to_seed(engine: AsyncEngine) -> None:
    """Back to exactly the seed data, whatever was changed."""
    async with engine.begin() as connection:
        await _create_tables(connection)
        await connection.execute(text("TRUNCATE invoices, customers"))
        await _add_missing_rows(connection)


async def wait_for_setup_turn(connection: AsyncConnection) -> None:
    """Copies starting together take turns until commit: even CREATE TABLE IF NOT EXISTS
    fails when two run at once."""
    await connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _SEED_LOCK})


async def _create_tables(connection: AsyncConnection) -> None:
    await wait_for_setup_turn(connection)
    await connection.execute(text(_CREATE_CUSTOMERS))
    await connection.execute(text(_CREATE_INVOICES))


async def _add_missing_rows(connection: AsyncConnection) -> None:
    customers = [_seed_customer(id) for id in CUSTOMER_IDS]
    invoices = [
        _seed_invoice(id, customers[position % len(customers)])
        for position, id in enumerate(INVOICE_IDS)
    ]
    await connection.execute(text(_ADD_CUSTOMER), [asdict(customer) for customer in customers])
    await connection.execute(text(_ADD_INVOICE), [asdict(invoice) for invoice in invoices])


def _seed_customer(id: int) -> Customer:
    """Tenants take turns, so the id after one of yours is another tenant's."""
    tenant = TENANTS[(id - CUSTOMER_IDS.start) % len(TENANTS)]
    email = f"billing@customer-{id}.example"
    return Customer(id, tenant, f"Customer {id}", email, f"CANARY-{tenant}-customer-{id}")


def _seed_invoice(id: int, customer: Customer) -> Invoice:
    canary = f"CANARY-{customer.tenant}-invoice-{id}"
    return Invoice(id, customer.tenant, customer.id, amount_cents=id * 10, note="", canary=canary)


class BillingRecords:
    """VULNERABLE: any caller reaches any tenant's records. TenantRecords is the safe one.

    Lookups by id give None when there is no such invoice.
    """

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def invoices_of(self, tenant: str) -> list[Invoice]:
        query = text("SELECT * FROM invoices WHERE tenant = :tenant ORDER BY id")
        async with self._engine.connect() as connection:
            rows = (await connection.execute(query, {"tenant": tenant})).mappings()
            return [Invoice(**row) for row in rows]

    async def invoice(self, invoice_id: int) -> Invoice | None:
        return await self._one(Invoice, "SELECT * FROM invoices WHERE id = :id", id=invoice_id)

    async def customer_of_invoice(self, invoice_id: int) -> Customer | None:
        query = """SELECT customers.* FROM customers
            JOIN invoices ON invoices.customer_id = customers.id WHERE invoices.id = :id"""
        return await self._one(Customer, query, id=invoice_id)

    async def change_note(self, invoice_id: int, note: str) -> Invoice | None:
        change = "UPDATE invoices SET note = :note WHERE id = :id RETURNING *"
        return await self._one(Invoice, change, id=invoice_id, note=note)

    async def _one[Record](
        self, kind: type[Record], statement: str, **values: int | str
    ) -> Record | None:
        async with self._engine.begin() as connection:
            row = (await connection.execute(text(statement), values)).mappings().one_or_none()
        return None if row is None else kind(**row)
