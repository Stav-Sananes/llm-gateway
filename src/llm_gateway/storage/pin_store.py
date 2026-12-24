"""Postgres-backed PinStore. Same contract as the in-memory fake; see tests/contract."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, and_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Row
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql.dml import ReturningInsert

from llm_gateway.storage.tables import tool_pins
from llm_gateway.tools.pinning import (
    TRUSTED_ON_FIRST_SIGHT,
    FirstSight,
    PinsUnavailableError,
    ToolDefinition,
    ToolPin,
)


class PostgresPinStore:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def observe(
        self, definition: ToolDefinition, first_sight: FirstSight, at: datetime
    ) -> ToolPin:
        query = select(tool_pins).where(_is_tool(definition.server, definition.tool))
        async with self._transaction() as connection:
            # Nearly every observation is of a known definition: a read, no row lock.
            row = (await connection.execute(query)).one_or_none()
            if row is not None and definition.fingerprint in (
                row.approved_fingerprint,
                row.pending_fingerprint,
            ):
                return _pin(row)
            # Another gateway may have written since that read. The statement judges the row
            # again under its lock, and returns nothing if the definition is known by now.
            changed = await connection.execute(_record_unknown(definition, first_sight, at))
            row = changed.one_or_none() or (await connection.execute(query)).one()
            return _pin(row)

    async def approve(
        self, server: str, tool: str, fingerprint: str, by: str, at: datetime
    ) -> ToolPin | None:
        statement = (
            update(tool_pins)
            .where(_is_tool(server, tool), tool_pins.c.pending_fingerprint == fingerprint)
            .values(
                approved_fingerprint=tool_pins.c.pending_fingerprint,
                approved_definition=tool_pins.c.pending_definition,
                approved_by=by,
                approved_at=at,
                pending_fingerprint=None,
                pending_definition=None,
                pending_seen_at=None,
            )
            .returning(tool_pins)
        )
        async with self._transaction() as connection:
            row = (await connection.execute(statement)).one_or_none()
        return None if row is None else _pin(row)

    async def get(self, server: str, tool: str) -> ToolPin | None:
        query = select(tool_pins).where(_is_tool(server, tool))
        async with self._transaction() as connection:
            row = (await connection.execute(query)).one_or_none()
        return None if row is None else _pin(row)

    async def awaiting_approval(self) -> Sequence[ToolPin]:
        query = (
            select(tool_pins)
            .where(tool_pins.c.pending_fingerprint.is_not(None))
            .order_by(tool_pins.c.pending_seen_at, tool_pins.c.server, tool_pins.c.tool)
        )
        async with self._transaction() as connection:
            rows = (await connection.execute(query)).all()
        return [_pin(row) for row in rows]

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncConnection]:
        try:
            async with self._engine.begin() as connection:
                yield connection
        except (SQLAlchemyError, OSError, TimeoutError) as error:
            raise PinsUnavailableError(type(error).__name__) from error


def _is_tool(server: str, tool: str) -> ColumnElement[bool]:
    return and_(tool_pins.c.server == server, tool_pins.c.tool == tool)


def _record_unknown(
    definition: ToolDefinition, first_sight: FirstSight, at: datetime
) -> ReturningInsert[Any]:
    """Insert a new tool's pin, or replace a known tool's pending definition."""
    pending = {
        "pending_fingerprint": definition.fingerprint,
        "pending_definition": definition.canonical,
        "pending_seen_at": at,
    }
    approved = {
        "approved_fingerprint": definition.fingerprint,
        "approved_definition": definition.canonical,
        "approved_by": TRUSTED_ON_FIRST_SIGHT,
        "approved_at": at,
    }
    return (
        insert(tool_pins)
        .values(
            server=definition.server,
            tool=definition.tool,
            **(approved if first_sight is FirstSight.TRUST else pending),
        )
        .on_conflict_do_update(
            index_elements=["server", "tool"],
            set_=pending,
            where=and_(
                tool_pins.c.approved_fingerprint.is_distinct_from(definition.fingerprint),
                tool_pins.c.pending_fingerprint.is_distinct_from(definition.fingerprint),
            ),
        )
        .returning(tool_pins)
    )


def _pin(row: Row[Any]) -> ToolPin:
    def definition(canonical: str | None) -> ToolDefinition | None:
        return None if canonical is None else ToolDefinition(row.server, row.tool, canonical)

    return ToolPin(
        server=row.server,
        tool=row.tool,
        approved=definition(row.approved_definition),
        approved_by=row.approved_by,
        approved_at=row.approved_at,
        pending=definition(row.pending_definition),
        pending_seen_at=row.pending_seen_at,
    )
