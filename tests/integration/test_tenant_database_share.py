"""One tenant's waiting writes must not hold the connections that every tenant shares."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from uuid import UUID, uuid4

import anyio
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from llm_gateway.approvals.ports import ApprovalUnavailableError
from llm_gateway.audit.chain import AuditEvent
from llm_gateway.audit.ports import AuditUnavailableError
from llm_gateway.config import Settings
from llm_gateway.main import build_engine
from llm_gateway.storage.approval_store import PostgresApprovalStore
from llm_gateway.storage.audit_store import PostgresAuditStore
from llm_gateway.storage.pin_store import PostgresPinStore
from llm_gateway.storage.tenant_store import PostgresTenantStore
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.definition_check import DefinitionCheck
from llm_gateway.tools.model import ToolResult, ToolSpec
from llm_gateway.tools.pinning import FirstSight, PinsUnavailableError
from tests.contract.test_approval_store import an_approval
from tests.support.postgres import empty_tables

pytestmark = pytest.mark.anyio

NOW = datetime(2026, 12, 24, tzinfo=UTC)
POOL = 4
Write = Callable[[UUID], Awaitable[object]]


@pytest.fixture
async def engine(postgres_url: str) -> AsyncIterator[AsyncEngine]:
    """The gateway's own engine, with a pool that a few waiting writes would empty."""
    engine = build_engine(Settings(database_url=postgres_url, database_pool_size=POOL))
    engine.pool._max_overflow = 0  # type: ignore[attr-defined]
    try:
        await empty_tables(engine)
        yield engine
    finally:
        await engine.dispose()


async def new_tenant(engine: AsyncEngine) -> UUID:
    tenant = Tenant(uuid4(), f"t-{uuid4()}")
    await PostgresTenantStore(engine).add_tenant(tenant)
    return tenant.id


async def quiet_write_beside_a_stuck_tenant(
    engine: AsyncEngine, postgres_url: str, write: Write, lock: str
) -> None:
    """Hold the noisy tenant's lock elsewhere, as another replica would. Fails with the store's
    own error if the quiet tenant can't get a connection."""
    noisy, quiet = await new_tenant(engine), await new_tenant(engine)
    await write(noisy)
    elsewhere = build_engine(Settings(database_url=postgres_url))

    async def stuck() -> None:
        # Its own lock is held, so it may fail: that is its own trouble.
        with suppress(AuditUnavailableError, ApprovalUnavailableError, PinsUnavailableError):
            await write(noisy)

    try:
        async with elsewhere.connect() as other_replica:
            await other_replica.execute(text(lock), {"tenant": str(noisy)})
            async with anyio.create_task_group() as tasks:
                for _ in range(3 * POOL):
                    tasks.start_soon(stuck)
                await anyio.sleep(0.2)  # they wait for the lock by now, or for their turn

                await write(quiet)

                await other_replica.rollback()  # lets the stuck writes finish
    finally:
        await elsewhere.dispose()


async def test_audit_writes_waiting_for_one_tenants_chain_leave_connections_for_others(
    engine: AsyncEngine, postgres_url: str
) -> None:
    store = PostgresAuditStore(engine)

    async def write(tenant_id: UUID) -> None:
        await store.append(AuditEvent(tenant_id, "test", NOW, {}))

    await quiet_write_beside_a_stuck_tenant(
        engine, postgres_url, write,
        "SELECT 1 FROM audit_heads WHERE tenant_id = CAST(:tenant AS uuid) FOR UPDATE",
    )  # fmt: skip


@pytest.mark.parametrize("kind", ["holds", "cancels"])
async def test_approval_writes_waiting_for_one_tenants_lock_leave_connections_for_others(
    engine: AsyncEngine, postgres_url: str, kind: str
) -> None:
    store = PostgresApprovalStore(engine)

    async def write(tenant_id: UUID) -> None:
        if kind == "holds":
            await store.hold(an_approval(tenant_id), max_pending=100, now=NOW)
        else:
            await store.cancel(tenant_id, uuid4().hex, NOW)

    await quiet_write_beside_a_stuck_tenant(
        engine, postgres_url, write,
        "SELECT pg_advisory_xact_lock(hashtextextended('approvals:' || CAST(:tenant AS text), 0))",
    )  # fmt: skip


class OneTool:
    """A server whose tool is different every time, so that each look at it is recorded."""

    async def list_tools(self, tenant: Tenant) -> list[ToolSpec]:
        return await self.tools_of(tenant, tenant.name)

    async def tools_of(self, tenant: Tenant, server: str, within_s: float = 0) -> list[ToolSpec]:
        return [ToolSpec(tenant.name, "read", str(uuid4()), {"type": "object"})]

    async def call(self, *_: object) -> ToolResult:
        raise NotImplementedError


async def test_definitions_waiting_for_one_servers_lock_leave_connections_for_others(
    engine: AsyncEngine, postgres_url: str
) -> None:
    check = DefinitionCheck(OneTool(), PostgresPinStore(engine), FirstSight.HOLD)

    async def write(tenant_id: UUID) -> None:
        # Each tenant uses a server of its own here, named after it.
        await check.approved_tools(Tenant(tenant_id, str(tenant_id)))

    await quiet_write_beside_a_stuck_tenant(
        engine, postgres_url, write,
        "SELECT pg_advisory_xact_lock(hashtextextended('tool_pins:' || CAST(:tenant AS text), 0))",
    )  # fmt: skip
