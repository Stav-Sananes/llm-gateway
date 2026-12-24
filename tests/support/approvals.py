"""For tests: an ApprovalStore with the same rules as Postgres, and the client of a held call."""

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from uuid import UUID

import anyio

from llm_gateway.approvals.hold import PatientWaiter
from llm_gateway.approvals.model import CANCELLED_BY_CLIENT, GATEWAY, Approval, ApprovalStatus
from llm_gateway.approvals.ports import (
    CANCEL_REMEMBERED,
    ApprovalUnavailableError,
    TooManyPendingError,
)
from llm_gateway.tenancy.ports import TenantStoreUnavailableError


class FakeCaller(PatientWaiter):
    """A client with a valid key, until a test says otherwise."""

    def __init__(self) -> None:
        self.left = False
        self.valid = True
        self.store_down = False
        self.answers_after_s = 0.0

    def has_left(self) -> bool:
        return self.left

    async def key_still_valid(self) -> bool:
        await anyio.sleep(self.answers_after_s)
        if self.store_down:
            raise TenantStoreUnavailableError("connection to 10.0.0.5 refused")
        return self.valid


class InMemoryApprovalStore:
    def __init__(self) -> None:
        self.approvals: dict[UUID, Approval] = {}
        self.cancelled: dict[tuple[UUID, str], datetime] = {}
        self.down = False
        self.held = anyio.Event()  # set once anything is held: a test's cue to decide

    async def hold(self, approval: Approval, max_pending: int, now: datetime) -> None:
        await self._round_trip()
        waiting = [
            a
            for a in self.approvals.values()
            if a.tenant_id == approval.tenant_id
            and a.status is ApprovalStatus.PENDING
            and a.expires_at > now
        ]
        if len(waiting) >= max_pending:
            raise TooManyPendingError(f"{len(waiting)} calls already wait for approval")
        cancelled_at = self.cancelled.get((approval.tenant_id, approval.cancel_ref or ""))
        if cancelled_at is not None and cancelled_at > now - CANCEL_REMEMBERED:
            approval = _cancelled(approval, now)
        self.approvals[approval.id] = approval
        self.held.set()

    async def cancel(self, tenant_id: UUID, cancel_ref: str, at: datetime) -> None:
        await self._round_trip()
        self.cancelled[tenant_id, cancel_ref] = at
        for a in list(self.approvals.values()):
            if (a.tenant_id, a.cancel_ref, a.status) == (
                tenant_id, cancel_ref, ApprovalStatus.PENDING
            ):  # fmt: skip
                self.approvals[a.id] = _cancelled(a, at)

    async def get(self, approval_id: UUID) -> Approval | None:
        await self._round_trip()
        return self.approvals.get(approval_id)

    async def decide(
        self,
        approval_id: UUID,
        status: ApprovalStatus,
        by: str,
        at: datetime,
        note: str | None = None,
    ) -> Approval | None:
        await self._round_trip()
        current = self.approvals.get(approval_id)
        if current is None or current.status is not ApprovalStatus.PENDING:
            return None
        decided = replace(current, status=status, decided_at=at, decided_by=by, note=note)
        self.approvals[approval_id] = decided
        return decided

    async def pending(self, now: datetime) -> Sequence[Approval]:
        await self._round_trip()
        waiting = [
            a
            for a in self.approvals.values()
            if a.status is ApprovalStatus.PENDING and a.expires_at > now
        ]
        return sorted(waiting, key=lambda a: a.requested_at)

    async def _round_trip(self) -> None:
        await anyio.lowlevel.checkpoint()  # like a network round trip, yields to the loop
        if self.down:
            raise ApprovalUnavailableError("postgres down")


def _cancelled(approval: Approval, at: datetime) -> Approval:
    return replace(
        approval, status=ApprovalStatus.ABANDONED, decided_at=at, decided_by=GATEWAY,
        note=CANCELLED_BY_CLIENT,
    )  # fmt: skip
