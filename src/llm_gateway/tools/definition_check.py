"""Only a tool whose definition a person approved is listed or run (see pinning.py), and only
with arguments which that definition declares. A server ignores the others, but the policy and
the person who approves the call would believe them.

A call is checked against what the server offers at that moment, not against an earlier
listing: the server can change a tool in between. It can still change it after this check,
and it can change what a tool does without touching the definition. Neither shows here.
"""

import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from llm_gateway.limits.answer_room import AnswerRoom
from llm_gateway.limits.turns import NoTurnError, TenantTurns
from llm_gateway.policy.model import ToolCall
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import ToolSpec, UnknownToolError, UpstreamUnavailableError
from llm_gateway.tools.pinning import (
    FirstSight,
    PinStore,
    PinsUnavailableError,
    ToolDefinition,
    ToolKey,
    ToolPin,
    UnpinnableDefinitionError,
    definition_of,
)
from llm_gateway.tools.ports import UpstreamServers

logger = logging.getLogger(__name__)

_SHOWN_NAME_CHARS = 60  # whoever chose the name also chose its length

PINS_UNAVAILABLE = "The approved tool definitions can't be read right now."


@dataclass(frozen=True)
class Refusal:
    """Why a call was not sent. Neither text quotes the server, and what they quote of the
    client is short and escaped: the cause is logged too."""

    cause: str  # for the audit chain
    message: str  # for the client


@dataclass(frozen=True)
class CheckedTool:
    """The definition a call was judged with. A call with a `refusal` must not be sent."""

    fingerprint: str | None = None
    approved_by: str | None = None
    refusal: Refusal | None = None

    @property
    def evidence(self) -> Mapping[str, Any]:
        return {
            "definition_sha256": self.fingerprint,
            "definition_approved_by": self.approved_by,
        }


class DefinitionCheck:
    def __init__(
        self,
        upstreams: UpstreamServers,
        pins: PinStore,
        first_sight: FirstSight,
        room: AnswerRoom | None = None,  # the one that `upstreams` reads into
    ) -> None:
        self._upstreams = upstreams
        self._pins = pins
        self._first_sight = first_sight
        self._room = room or AnswerRoom()
        # A new definition waits for a lock on its server, with a database connection in hand.
        # So one tenant only gets this many connections here.
        self._turns = TenantTurns(per_tenant=2)

    async def approved_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        """Raises PinsUnavailableError: an empty list would say that there are no tools."""
        specs = await self._upstreams.list_tools(tenant)
        definitions, _ = _definitions(specs)
        pins = await self._observe(tenant, definitions)
        return [spec for spec in specs if _approved(definitions.get(_key(spec)), pins)]

    async def check(self, tenant: Tenant, call: ToolCall, within_s: float) -> CheckedTool:
        """Fetch the tool's definition from its server now, and compare it with the approved one.
        Then compare the call's arguments with that definition."""
        async with self._room.stay(tenant.id):  # a long list is gone before the tool runs
            return await self._check(tenant, call, within_s)

    async def _check(self, tenant: Tenant, call: ToolCall, within_s: float) -> CheckedTool:
        try:
            offered = await self._upstreams.tools_of(tenant, call.server, within_s)
        except UnknownToolError as error:
            return CheckedTool(refusal=unavailable(call, str(error)))
        except UpstreamUnavailableError as error:
            return CheckedTool(refusal=unavailable(call, f"{call.server}: {error}"))
        specs = [spec for spec in offered if spec.name == call.tool]
        if not specs:
            return CheckedTool(refusal=unavailable(call, f"{call.server} offers no such tool"))
        definitions, refused = _definitions(specs)
        if refused:
            return CheckedTool(refusal=_refused_definition(call, refused[_key(specs[0])]))
        definition = definitions[_key(specs[0])]
        try:
            pins = await self._observe(tenant, definitions)
        except PinsUnavailableError as error:
            message = f"{PINS_UNAVAILABLE} The call was not sent."
            return CheckedTool(
                refusal=Refusal(f"approved definitions unavailable: {error}", message)
            )
        if not _approved(definition, pins):
            return CheckedTool(definition.fingerprint, refusal=_waiting_for_review(call))
        # From here on `definition` is the approved one, to the letter.
        return CheckedTool(
            definition.fingerprint,
            pins[definition.key].approved_by,
            _undeclared_arguments(call, definition),
        )

    async def check_again(
        self, tenant: Tenant, call: ToolCall, before: CheckedTool, within_s: float
    ) -> CheckedTool:
        """After a wait. A newer definition doesn't do, even an approved one: whoever let this
        call through did so for the tool as it was."""
        now = await self.check(tenant, call, within_s)
        if now.refusal is None and now.fingerprint != before.fingerprint:
            return CheckedTool(now.fingerprint, now.approved_by, _changed_meanwhile(call))
        return now

    async def on_file(self, call: ToolCall) -> CheckedTool:
        """The approved definition, without asking the server: enough to record a denial."""
        try:
            pin = await self._pins.get(call.server, call.tool)
        except PinsUnavailableError:
            return CheckedTool()
        if pin is None or pin.approved is None:
            return CheckedTool()
        return CheckedTool(pin.approved.fingerprint, pin.approved_by)

    async def _observe(
        self, tenant: Tenant, definitions: Mapping[ToolKey, ToolDefinition]
    ) -> Mapping[ToolKey, ToolPin]:
        now = datetime.now(UTC)
        try:
            async with self._turns.turn(tenant.id):
                pins = await self._pins.observe(list(definitions.values()), self._first_sight, now)
        except NoTurnError as error:
            raise PinsUnavailableError(str(error)) from error
        for (server, tool), pin in pins.items():
            if pin.pending_seen_at == now:  # once per change, not once per request
                logger.warning(
                    "tool %s of %s is new or has changed, and waits for review "
                    "(llm-gateway tools list)", tool, server,
                )  # fmt: skip
        return pins


def unavailable(call: ToolCall, cause: str) -> Refusal:
    return Refusal(cause, f"{call.qualified_name} is unavailable. The call was not sent.")


def _waiting_for_review(call: ToolCall) -> Refusal:
    return Refusal(
        "definition not approved",
        f"{call.qualified_name} is waiting for review: its definition is new or has changed. "
        "The call was not sent.",
    )


def _refused_definition(call: ToolCall, reason: str) -> Refusal:
    """Nobody can approve it, so "waiting for review" would send people looking in vain."""
    return Refusal(
        f"definition refused: {reason}",
        f"{call.qualified_name} can't be used: {reason}. The call was not sent.",
    )


def _undeclared_arguments(call: ToolCall, approved: ToolDefinition) -> Refusal | None:
    declared = approved.argument_names
    undeclared = [name for name in call.arguments if name not in declared]
    if not undeclared:
        return None
    which = _quoted(undeclared[0])
    if len(undeclared) > 1:
        which += f" and {len(undeclared) - 1} more"
    return Refusal(
        f"undeclared argument {which}",
        f"{call.qualified_name} does not declare the argument {which}. The call was not sent.",
    )


def _quoted(name: str) -> str:
    """As ASCII JSON, so that it can't start a line or hide a part of one."""
    shown = json.dumps(name[:_SHOWN_NAME_CHARS])
    return shown if len(name) <= _SHOWN_NAME_CHARS else f"{shown} (cut, {len(name)} characters)"


def _changed_meanwhile(call: ToolCall) -> Refusal:
    return Refusal(
        "definition changed while the call waited for approval",
        f"{call.qualified_name} changed while the call waited for approval. The call was not sent.",
    )


def _key(spec: ToolSpec) -> ToolKey:
    return spec.server, spec.name


def _definitions(
    specs: Sequence[ToolSpec],
) -> tuple[dict[ToolKey, ToolDefinition], dict[ToolKey, str]]:
    """What can be approved, and why each other tool is refused; one doesn't stop the others."""
    offered = Counter(_key(spec) for spec in specs)
    definitions, refused = {}, {}
    for spec in specs:
        try:
            if offered[_key(spec)] > 1:
                raise UnpinnableDefinitionError("the server offers this name more than once")
            definitions[_key(spec)] = definition_of(spec)
        except UnpinnableDefinitionError as error:
            refused[_key(spec)] = str(error)
            logger.warning("tool %s of %s is refused: %s", _quoted(spec.name), spec.server, error)
    return definitions, refused


def _approved(definition: ToolDefinition | None, pins: Mapping[ToolKey, ToolPin]) -> bool:
    pin = pins.get(definition.key) if definition else None
    return pin is not None and definition is not None and pin.approves(definition)
