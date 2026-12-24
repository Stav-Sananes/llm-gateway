"""Postgres-backed ApprovalStore. Same contract as the in-memory fake; see tests/contract."""

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Update, delete, exists, func, insert, select, text, update
from sqlalchemy.dialects.postgresql import insert as upsert
from sqlalchemy.engine import Row
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from llm_gateway.approvals.model import CANCELLED_BY_CLIENT, GATEWAY, Approval, ApprovalStatus
from llm_gateway.approvals.ports import (
    CANCEL_REMEMBERED,
    ApprovalUnavailableError,
    TooManyPendingError,
)
from llm_gateway.limits.turns import NoTurnError, TenantTurns
from llm_gateway.storage.tables import approvals, cancelled_calls

_UNAVAILABLE = (NoTurnError, SQLAlchemyError, OSError, TimeoutError)


class PostgresApprovalStore:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine
        # _one_at_a_time makes a tenant's writes wait for each other: here, without a connection.
        self._turns = TenantTurns()

    async def hold(self, approval: Approval, max_pending: int, now: datetime) -> None:
        waiting = (
            select(func.count())
            .select_from(approvals)
            .where(
                approvals.c.tenant_id == approval.tenant_id,
                approvals.c.status == ApprovalStatus.PENDING.value,
                approvals.c.expires_at > now,
            )
        )
        try:
            async with self._turns.turn(approval.tenant_id), self._engine.begin() as connection:
                # One tenant's holds are counted and added one at a time, so concurrent
                # calls can't all slip under the limit together.
                await _one_at_a_time(connection, approval.tenant_id)
                if (await connection.execute(waiting)).scalar_one() >= max_pending:
                    raise TooManyPendingError(f"{max_pending} calls already wait for approval")
                await connection.execute(insert(approvals).values(**_columns(approval)))
                if approval.cancel_ref is not None:
                    already = exists().where(
                        cancelled_calls.c.tenant_id == approval.tenant_id,
                        cancelled_calls.c.cancel_ref == approval.cancel_ref,
                        cancelled_calls.c.cancelled_at > now - CANCEL_REMEMBERED,
                    )
                    await connection.execute(
                        _abandon(now).where(approvals.c.id == approval.id, already)
                    )
        except _UNAVAILABLE as error:
            raise ApprovalUnavailableError(type(error).__name__) from error

    async def cancel(self, tenant_id: UUID, cancel_ref: str, at: datetime) -> None:
        waiting = _abandon(at).where(
            approvals.c.tenant_id == tenant_id, approvals.c.cancel_ref == cancel_ref
        )
        forgotten = delete(cancelled_calls).where(
            cancelled_calls.c.tenant_id == tenant_id,
            cancelled_calls.c.cancelled_at <= at - CANCEL_REMEMBERED,
        )
        remembered = (
            upsert(cancelled_calls)
            .values(tenant_id=tenant_id, cancel_ref=cancel_ref, cancelled_at=at)
            .on_conflict_do_nothing()
        )
        try:
            async with self._turns.turn(tenant_id), self._engine.begin() as connection:
                # The same lock as hold: the call is either parked already, and abandoned
                # here, or parked after this commits, and then finds the cancel.
                await _one_at_a_time(connection, tenant_id)
                if (await connection.execute(waiting)).rowcount == 0:
                    await connection.execute(forgotten)
                    await connection.execute(remembered)
        except _UNAVAILABLE as error:
            raise ApprovalUnavailableError(type(error).__name__) from error

    async def get(self, approval_id: UUID) -> Approval | None:
        query = select(approvals).where(approvals.c.id == approval_id)
        try:
            async with self._engine.connect() as connection:
                row = (await connection.execute(query)).one_or_none()
        except _UNAVAILABLE as error:
            raise ApprovalUnavailableError(type(error).__name__) from error
        return None if row is None else _approval(row)

    async def decide(
        self,
        approval_id: UUID,
        status: ApprovalStatus,
        by: str,
        at: datetime,
        note: str | None = None,
    ) -> Approval | None:
        statement = (
            update(approvals)
            .where(
                approvals.c.id == approval_id,
                approvals.c.status == ApprovalStatus.PENDING.value,  # first decision wins
            )
            .values(status=status.value, decided_at=at, decided_by=by, note=note)
            .returning(approvals)
        )
        try:
            async with self._engine.begin() as connection:
                row = (await connection.execute(statement)).one_or_none()
        except _UNAVAILABLE as error:
            raise ApprovalUnavailableError(type(error).__name__) from error
        return None if row is None else _approval(row)

    async def pending(self, now: datetime) -> Sequence[Approval]:
        query = (
            select(approvals)
            .where(
                approvals.c.status == ApprovalStatus.PENDING.value,
                approvals.c.expires_at > now,
            )
            .order_by(approvals.c.requested_at)
        )
        try:
            async with self._engine.connect() as connection:
                rows = (await connection.execute(query)).all()
        except _UNAVAILABLE as error:
            raise ApprovalUnavailableError(type(error).__name__) from error
        return [_approval(row) for row in rows]


async def _one_at_a_time(connection: AsyncConnection, tenant_id: UUID) -> None:
    """Until this transaction ends, no other one holds or cancels a call of this tenant."""
    await connection.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:tenant, 0))"),
        {"tenant": f"approvals:{tenant_id}"},
    )


def _abandon(at: datetime) -> Update:
    """Pending approvals only, like every decision: an approved call stays approved."""
    return (
        update(approvals)
        .where(approvals.c.status == ApprovalStatus.PENDING.value)
        .values(
            status=ApprovalStatus.ABANDONED.value,
            decided_at=at,
            decided_by=GATEWAY,
            note=CANCELLED_BY_CLIENT,
        )
    )


def _columns(approval: Approval) -> dict[str, Any]:
    return {
        "id": approval.id,
        "tenant_id": approval.tenant_id,
        "tenant_name": approval.tenant_name,
        "tool": approval.tool,
        "arguments": json.dumps(approval.arguments, sort_keys=True),
        "reasons": json.dumps(list(approval.reasons)),
        "status": approval.status.value,
        "requested_at": approval.requested_at,
        "expires_at": approval.expires_at,
        "decided_at": approval.decided_at,
        "decided_by": approval.decided_by,
        "note": approval.note,
        "cancel_ref": approval.cancel_ref,
    }


def _approval(row: Row[Any]) -> Approval:
    return Approval(
        id=row.id,
        tenant_id=row.tenant_id,
        tenant_name=row.tenant_name,
        tool=row.tool,
        arguments=json.loads(row.arguments),
        reasons=tuple(json.loads(row.reasons)),
        status=ApprovalStatus(row.status),
        requested_at=row.requested_at,
        expires_at=row.expires_at,
        decided_at=row.decided_at,
        decided_by=row.decided_by,
        note=row.note,
        cancel_ref=row.cancel_ref,
    )
