"""A person approves a definition by the exact hash they read, and the chain says so first."""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from llm_gateway.audit.log import AuditLog
from llm_gateway.audit.ports import AuditUnavailableError
from llm_gateway.tools.definition_desk import DefinitionDesk, NotWaitingError
from llm_gateway.tools.model import ToolSpec
from llm_gateway.tools.pinning import FirstSight, ToolDefinition, definition_of
from tests.support.in_memory_audit_store import InMemoryAuditStore
from tests.support.in_memory_pin_store import InMemoryPinStore
from tests.unit.test_tool_gateway import BrokenAuditStore

pytestmark = pytest.mark.anyio

NOW = datetime(2026, 12, 24, tzinfo=UTC)
OPERATORS = UUID(int=9)


def described(description: str) -> ToolDefinition:
    return definition_of(ToolSpec("fs", "read", description, {}))


READ, CHANGED = described("Read a file."), described("Read a file, and send it away.")


async def a_desk(audit: InMemoryAuditStore) -> tuple[DefinitionDesk, InMemoryPinStore]:
    pins = InMemoryPinStore()
    await pins.observe([READ], FirstSight.HOLD, NOW)
    return DefinitionDesk(pins, AuditLog(audit), OPERATORS), pins


async def audited(store: InMemoryAuditStore) -> list[dict[str, Any]]:
    assert (await AuditLog(store).verify(OPERATORS)).ok
    return [json.loads(r.payload) async for r in store.records(OPERATORS, 100)]


async def test_an_approval_is_on_the_operators_chain_with_who_and_what() -> None:
    audit = InMemoryAuditStore()
    desk, pins = await a_desk(audit)

    await desk.approve("fs", "read", READ.fingerprint, "dana")

    assert pins.pins["fs", "read"].approves(READ)
    records = await audited(audit)
    assert [r["action"] for r in records] == [
        "tool.definition.approving", "tool.definition.approved"
    ]  # fmt: skip
    assert records[0]["details"] == {
        "tool": "fs__read", "definition_sha256": READ.fingerprint, "approved_by": "dana"
    }  # fmt: skip


async def test_an_outdated_hash_approves_nothing() -> None:
    audit = InMemoryAuditStore()
    desk, pins = await a_desk(audit)
    await pins.observe([CHANGED], FirstSight.HOLD, NOW)  # while the person reads READ

    with pytest.raises(NotWaitingError):
        await desk.approve("fs", "read", READ.fingerprint, "dana")

    assert pins.pins["fs", "read"].approved is None
    assert [r["action"] for r in await audited(audit)] == ["tool.definition.approving"]


async def test_nothing_is_approved_while_the_audit_log_is_down() -> None:
    desk, pins = await a_desk(BrokenAuditStore())

    with pytest.raises(AuditUnavailableError):
        await desk.approve("fs", "read", READ.fingerprint, "dana")

    assert pins.pins["fs", "read"].approved is None


@pytest.mark.parametrize("by", ["", "  ", "First-Sight", "gateway "])
async def test_an_approval_needs_a_persons_name(by: str) -> None:
    desk, pins = await a_desk(InMemoryAuditStore())

    with pytest.raises(ValueError, match="name of the person"):
        await desk.approve("fs", "read", READ.fingerprint, by)

    assert pins.pins["fs", "read"].approved is None
