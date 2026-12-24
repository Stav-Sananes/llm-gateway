"""Dict-backed PinStore for tests, with the same rules as Postgres."""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime

import anyio

from llm_gateway.tools.pinning import (
    MAX_PINS_PER_SERVER,
    TRUSTED_ON_FIRST_SIGHT,
    FirstSight,
    PinsUnavailableError,
    ToolDefinition,
    ToolKey,
    ToolPin,
)

_NEVER = datetime.min.replace(tzinfo=UTC)


class InMemoryPinStore:
    def __init__(self) -> None:
        self.pins: dict[tuple[str, str], ToolPin] = {}
        self.down = False

    async def observe(
        self, definitions: Sequence[ToolDefinition], first_sight: FirstSight, at: datetime
    ) -> dict[ToolKey, ToolPin]:
        await self._round_trip()
        for definition in definitions:
            self._observe(definition, first_sight, at)
        return {d.key: self.pins[d.key] for d in definitions if d.key in self.pins}

    def _observe(self, definition: ToolDefinition, first_sight: FirstSight, at: datetime) -> None:
        key = definition.key
        pin = self.pins.get(key)
        if pin is None and sum(k[0] == key[0] for k in self.pins) >= MAX_PINS_PER_SERVER:
            return
        if pin is None and first_sight is FirstSight.TRUST:
            pin = ToolPin(*key, definition, approved_by=TRUSTED_ON_FIRST_SIGHT, approved_at=at)
        elif pin is None:
            pin = ToolPin(*key, pending=definition, pending_seen_at=at)
        elif definition not in (pin.approved, pin.pending):
            pin = replace(pin, pending=definition, pending_seen_at=at)
        self.pins[key] = pin

    async def approve(
        self, server: str, tool: str, fingerprint: str, by: str, at: datetime
    ) -> ToolPin | None:
        await self._round_trip()
        pin = self.pins.get((server, tool))
        if pin is None or pin.pending is None or pin.pending.fingerprint != fingerprint:
            return None
        approved = ToolPin(server, tool, pin.pending, approved_by=by, approved_at=at)
        self.pins[server, tool] = approved
        return approved

    async def get(self, server: str, tool: str) -> ToolPin | None:
        await self._round_trip()
        return self.pins.get((server, tool))

    async def awaiting_approval(self) -> Sequence[ToolPin]:
        await self._round_trip()
        waiting = [pin for pin in self.pins.values() if pin.pending is not None]
        return sorted(waiting, key=lambda p: (p.pending_seen_at or _NEVER, p.server, p.tool))

    async def _round_trip(self) -> None:
        await anyio.lowlevel.checkpoint()  # like a network round trip, yields to the loop
        if self.down:
            raise PinsUnavailableError("postgres down")
