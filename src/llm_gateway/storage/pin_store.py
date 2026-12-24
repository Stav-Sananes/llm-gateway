"""Postgres-backed PinStore. Same contract as the in-memory fake; see tests/contract."""

import logging
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from sqlalchemy import ColumnElement, and_, select, text, tuple_, update
from sqlalchemy.dialects.postgresql import Insert, insert
from sqlalchemy.engine import Row
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from llm_gateway.storage.tables import tool_pins
from llm_gateway.tools.pinning import (
    MAX_PINS_PER_SERVER,
    TRUSTED_ON_FIRST_SIGHT,
    FirstSight,
    PinsUnavailableError,
    ToolDefinition,
    ToolKey,
    ToolPin,
)

logger = logging.getLogger(__name__)


class PostgresPinStore:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def observe(
        self, definitions: Sequence[ToolDefinition], first_sight: FirstSight, at: datetime
    ) -> dict[ToolKey, ToolPin]:
        if not definitions:
            return {}
        async with self._transaction() as connection:
            # Nearly every observation is of known definitions: one read, no lock.
            pins = await _pins_of(connection, definitions)
            if unknown := [d for d in definitions if not _knows(pins.get(d.key), d)]:
                await _lock_servers(connection, {d.server for d in unknown})
                if fitting := await _within_the_cap(connection, unknown):
                    # Another gateway may have written since that read: the statement judges
                    # each row again.
                    await connection.execute(_record_unknown(fitting, first_sight, at))
                pins = await _pins_of(connection, definitions)
        return pins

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


async def _pins_of(
    connection: AsyncConnection, definitions: Sequence[ToolDefinition]
) -> dict[ToolKey, ToolPin]:
    keys = [d.key for d in definitions]
    query = select(tool_pins).where(tuple_(tool_pins.c.server, tool_pins.c.tool).in_(keys))
    return {(row.server, row.tool): _pin(row) for row in await connection.execute(query)}


def _knows(pin: ToolPin | None, definition: ToolDefinition) -> bool:
    return pin is not None and definition in (pin.approved, pin.pending)


async def _lock_servers(connection: AsyncConnection, servers: set[str]) -> None:
    """One gateway at a time adds a server's pins, so that together they keep to the cap.
    In a fixed order, or two gateways could each wait for the other."""
    for server in sorted(servers):
        await connection.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:server, 0))"),
            {"server": f"tool_pins:{server}"},
        )


async def _within_the_cap(
    connection: AsyncConnection, unknown: Sequence[ToolDefinition]
) -> list[ToolDefinition]:
    query = select(tool_pins.c.server, tool_pins.c.tool).where(
        tool_pins.c.server.in_({d.server for d in unknown})
    )
    pinned = {(row.server, row.tool) for row in await connection.execute(query)}
    used = Counter(server for server, _ in pinned)
    fitting = []
    for definition in unknown:
        if definition.key not in pinned:
            if used[definition.server] >= MAX_PINS_PER_SERVER:
                logger.warning("%s has too many pins: a new tool is held", definition.server)
                continue
            used[definition.server] += 1
        fitting.append(definition)
    return fitting


def _record_unknown(
    definitions: Sequence[ToolDefinition], first_sight: FirstSight, at: datetime
) -> Insert:
    """Insert new tools' pins, or replace known tools' pending definitions."""
    trusted = first_sight is FirstSight.TRUST
    state = "approved" if trusted else "pending"
    seen = (
        {"approved_by": TRUSTED_ON_FIRST_SIGHT, "approved_at": at}
        if trusted
        else {"pending_seen_at": at}
    )
    statement = insert(tool_pins).values(
        [
            {
                "server": d.server,
                "tool": d.tool,
                f"{state}_fingerprint": d.fingerprint,
                f"{state}_definition": d.canonical,
            }
            | seen
            for d in definitions
        ]
    )
    fingerprint = statement.excluded[f"{state}_fingerprint"]
    return statement.on_conflict_do_update(
        index_elements=["server", "tool"],
        set_={
            "pending_fingerprint": fingerprint,
            "pending_definition": statement.excluded[f"{state}_definition"],
            "pending_seen_at": at,
        },
        where=and_(
            tool_pins.c.approved_fingerprint.is_distinct_from(fingerprint),
            tool_pins.c.pending_fingerprint.is_distinct_from(fingerprint),
        ),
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
