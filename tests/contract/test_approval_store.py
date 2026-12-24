"""Behaviour every ApprovalStore must have: each test runs against the fake and real Postgres."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from llm_gateway.approvals.model import CANCELLED_BY_CLIENT, GATEWAY, Approval, ApprovalStatus
from llm_gateway.approvals.ports import CANCEL_REMEMBERED, ApprovalStore, TooManyPendingError
from llm_gateway.config import Settings
from llm_gateway.main import build_engine
from llm_gateway.storage.approval_store import PostgresApprovalStore
from llm_gateway.storage.tenant_store import PostgresTenantStore
from llm_gateway.tenancy.model import Tenant
from tests.support.approvals import InMemoryApprovalStore
from tests.support.postgres import empty_tables

pytestmark = pytest.mark.anyio

NOW = datetime(2026, 11, 5, 12, 0, tzinfo=UTC)


@dataclass
class Subject:
    store: ApprovalStore
    engine: AsyncEngine | None = None

    async def new_tenant(self) -> UUID:
        tenant = Tenant(id=uuid4(), name=f"t-{uuid4()}")
        if self.engine is not None:  # approvals reference a real tenant row
            await PostgresTenantStore(self.engine).add_tenant(tenant)
        return tenant.id


@pytest.fixture(params=["memory", "postgres"])
async def subject(request: pytest.FixtureRequest) -> AsyncIterator[Subject]:
    if request.param == "memory":
        yield Subject(InMemoryApprovalStore())
        return
    engine = build_engine(Settings(database_url=request.getfixturevalue("postgres_url")))
    try:
        await empty_tables(engine)
        yield Subject(PostgresApprovalStore(engine), engine)
    finally:
        await engine.dispose()


def an_approval(tenant_id: UUID, at: datetime = NOW, ttl_s: float = 120) -> Approval:
    return Approval(
        id=uuid4(),
        tenant_id=tenant_id,
        tenant_name="acme",
        tool="fs__move_file",
        arguments={"source": "/sandbox/a", "destination": "/sandbox/b", "n": [1, 2.5, None]},
        reasons=("fs-move-needs-approval",),
        status=ApprovalStatus.PENDING,
        requested_at=at,
        expires_at=at + timedelta(seconds=ttl_s),
    )


async def test_a_held_approval_reads_back_exactly(subject: Subject) -> None:
    approval = an_approval(await subject.new_tenant())

    await subject.store.hold(approval, max_pending=10, now=NOW)

    assert await subject.store.get(approval.id) == approval
    assert await subject.store.get(uuid4()) is None


async def test_a_decision_moves_it_out_of_pending_once(subject: Subject) -> None:
    approval = an_approval(await subject.new_tenant())
    await subject.store.hold(approval, max_pending=10, now=NOW)
    later = NOW + timedelta(seconds=5)

    approved = await subject.store.decide(approval.id, ApprovalStatus.APPROVED, "ops", later, "ok")
    second = await subject.store.decide(approval.id, ApprovalStatus.EXPIRED, "gateway", later)

    assert approved == replace(
        approval, status=ApprovalStatus.APPROVED, decided_at=later, decided_by="ops", note="ok"
    )
    assert second is None  # the first decision stands
    assert await subject.store.get(approval.id) == approved


async def test_two_deciding_at_once_exactly_one_wins(subject: Subject) -> None:
    approval = an_approval(await subject.new_tenant())
    await subject.store.hold(approval, max_pending=10, now=NOW)

    results = await asyncio.gather(
        *(
            subject.store.decide(approval.id, status, "x", NOW)
            for status in [ApprovalStatus.APPROVED, ApprovalStatus.EXPIRED] * 4
        )
    )

    assert len([r for r in results if r is not None]) == 1


async def test_pending_lists_what_still_waits_oldest_first(subject: Subject) -> None:
    tenant = await subject.new_tenant()
    newer = an_approval(tenant, at=NOW)
    older = an_approval(tenant, at=NOW - timedelta(seconds=30))
    expired = an_approval(tenant, at=NOW - timedelta(seconds=300))
    decided = an_approval(tenant, at=NOW - timedelta(seconds=10))
    for approval in (newer, older, expired, decided):
        await subject.store.hold(approval, max_pending=10, now=approval.requested_at)
    await subject.store.decide(decided.id, ApprovalStatus.REJECTED, "ops", NOW)

    assert [a.id for a in await subject.store.pending(NOW)] == [older.id, newer.id]


async def test_a_tenant_can_only_have_so_many_calls_waiting(subject: Subject) -> None:
    tenant, other = await subject.new_tenant(), await subject.new_tenant()
    for _ in range(2):
        await subject.store.hold(an_approval(tenant), max_pending=2, now=NOW)

    with pytest.raises(TooManyPendingError):
        await subject.store.hold(an_approval(tenant), max_pending=2, now=NOW)
    await subject.store.hold(an_approval(other), max_pending=2, now=NOW)  # its own limit


async def test_expired_and_decided_holds_dont_count_against_the_limit(subject: Subject) -> None:
    tenant = await subject.new_tenant()
    stale = an_approval(tenant, at=NOW - timedelta(seconds=300))  # its gateway died
    done = an_approval(tenant)
    await subject.store.hold(stale, max_pending=1, now=stale.requested_at)
    await subject.store.hold(done, max_pending=1, now=NOW)  # the stale one has expired
    await subject.store.decide(done.id, ApprovalStatus.APPROVED, "ops", NOW)

    await subject.store.hold(an_approval(tenant), max_pending=1, now=NOW)


async def test_concurrent_holds_cannot_all_slip_under_the_limit(subject: Subject) -> None:
    tenant = await subject.new_tenant()

    async def hold() -> bool:
        try:
            await subject.store.hold(an_approval(tenant), max_pending=3, now=NOW)
            return True
        except TooManyPendingError:
            return False

    held = await asyncio.gather(*(hold() for _ in range(10)))

    assert sum(held) == 3


def cancellable(tenant_id: UUID, ref: str = "call-7") -> Approval:
    return replace(an_approval(tenant_id), cancel_ref=ref)


async def test_a_cancel_abandons_the_waiting_call_and_a_decision_is_then_too_late(
    subject: Subject,
) -> None:
    approval = cancellable(await subject.new_tenant())
    await subject.store.hold(approval, max_pending=10, now=NOW)

    for _ in range(2):  # a repeated cancel changes nothing
        await subject.store.cancel(approval.tenant_id, "call-7", NOW)

    assert await subject.store.get(approval.id) == replace(
        approval, status=ApprovalStatus.ABANDONED, decided_at=NOW, decided_by=GATEWAY,
        note=CANCELLED_BY_CLIENT,
    )  # fmt: skip
    assert await subject.store.decide(approval.id, ApprovalStatus.APPROVED, "ops", NOW) is None


async def test_a_cancel_reaches_only_its_own_tenants_call_with_that_ref(subject: Subject) -> None:
    victim, other = await subject.new_tenant(), await subject.new_tenant()
    held = [cancellable(victim), cancellable(other, "call-8"), an_approval(other)]
    for approval in held:
        await subject.store.hold(approval, max_pending=10, now=NOW)

    await subject.store.cancel(other, "call-7", NOW)

    assert [await subject.store.get(a.id) for a in held] == held


async def test_a_cancel_that_overtakes_its_call_still_abandons_it(subject: Subject) -> None:
    tenant, other = await subject.new_tenant(), await subject.new_tenant()
    await subject.store.cancel(tenant, "call-7", NOW)
    await subject.store.cancel(tenant, "call-9", NOW - 2 * CANCEL_REMEMBERED)
    held = [cancellable(tenant), cancellable(other), cancellable(tenant, "call-9")]

    for approval in held:
        await subject.store.hold(approval, max_pending=10, now=NOW)

    found = [await subject.store.get(a.id) for a in held]
    assert [a and a.status.value for a in found] == ["abandoned", "pending", "pending"]


async def test_a_cancel_after_the_decision_changes_nothing(subject: Subject) -> None:
    approval = cancellable(await subject.new_tenant())
    await subject.store.hold(approval, max_pending=10, now=NOW)
    approved = await subject.store.decide(approval.id, ApprovalStatus.APPROVED, "ops", NOW)

    await subject.store.cancel(approval.tenant_id, "call-7", NOW)

    assert await subject.store.get(approval.id) == approved


async def test_a_cancel_racing_an_approval_leaves_exactly_one_of_them(subject: Subject) -> None:
    tenant = await subject.new_tenant()
    for n in range(20):
        approval = cancellable(tenant, f"call-{n}")
        await subject.store.hold(approval, max_pending=10, now=NOW)

        approved, _ = await asyncio.gather(
            subject.store.decide(approval.id, ApprovalStatus.APPROVED, "ops", NOW),
            subject.store.cancel(tenant, f"call-{n}", NOW),
        )

        final = await subject.store.get(approval.id)
        assert final is not None
        assert final.status is (ApprovalStatus.APPROVED if approved else ApprovalStatus.ABANDONED)


async def test_a_cancel_racing_its_own_call_is_never_lost(subject: Subject) -> None:
    tenant = await subject.new_tenant()
    for n in range(20):
        approval = cancellable(tenant, f"call-{n}")

        await asyncio.gather(
            subject.store.hold(approval, max_pending=10, now=NOW),
            subject.store.cancel(tenant, f"call-{n}", NOW),
        )

        final = await subject.store.get(approval.id)
        assert final is not None and final.status is ApprovalStatus.ABANDONED
