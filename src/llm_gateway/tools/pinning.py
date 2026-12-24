"""Remembering the tool definition a human approved, so a later change is noticed.

An upstream MCP server can reword a tool after it was reviewed (a "rug pull"), and the
description goes straight to the model. A pin keeps the approved definition next to the
latest different one seen, so the two can be compared before the new one is approved.
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol

from llm_gateway.tools.model import ToolSpec
from llm_gateway.tools.result_check import repeats_token
from llm_gateway.tools.text_rules import fault_in_name, fault_in_text, texts_in

TRUSTED_ON_FIRST_SIGHT = "first-sight"  # approved_by when no human looked at it

# Real definitions are a few KB. An upstream must not choose how much we store.
_MAX_DEFINITION_BYTES = 256 * 1024
# Over all time: above what one listing can hold, so that tools can be renamed.
MAX_PINS_PER_SERVER = 1000

# Schemas that accept no value at all, as JSON Schema and zod write them.
_NEVER: tuple[Any, ...] = (False, {"not": {}})

type ToolKey = tuple[str, str]  # server, tool


class UnpinnableDefinitionError(ValueError):
    """The definition can't be fingerprinted reliably, or breaks a rule for names and texts:
    treat it as unapproved. The message never quotes the server."""


@dataclass(frozen=True)
class ToolDefinition:
    """What an upstream says a tool is, as one canonical text."""

    server: str
    tool: str
    canonical: str  # ASCII JSON: invisible and look-alike characters show up as \u escapes

    @property
    def key(self) -> ToolKey:
        return self.server, self.tool

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(self.canonical.encode()).hexdigest()

    @property
    def argument_names(self) -> frozenset[str]:
        """The arguments a call may have: the names in the input schema's own `properties`.

        The schema is only read, never run: a pattern in it is the server's code. Names given
        in any other way (additionalProperties, patternProperties, allOf, $ref) don't count,
        because the person who approved the definition did not see them listed as arguments.
        """
        properties = json.loads(self.canonical)["input_schema"].get("properties")
        if not isinstance(properties, dict):
            return frozenset()
        return frozenset(name for name, schema in properties.items() if schema not in _NEVER)


def definition_of(spec: ToolSpec) -> ToolDefinition:
    """Raises UnpinnableDefinitionError."""
    if fault := fault_in_name(spec.name, spec.qualified_name):
        raise UnpinnableDefinitionError(fault)
    canonical = _exact_json(
        {
            "name": spec.name,
            "description": spec.description,
            "input_schema": dict(spec.input_schema),
            "annotations": None if spec.annotations is None else dict(spec.annotations),
        }
    )
    if len(canonical) > _MAX_DEFINITION_BYTES:
        raise UnpinnableDefinitionError(f"the definition is {len(canonical)} bytes")
    _check_texts(spec)
    if spec.sent_token and repeats_token(canonical, spec.sent_token):
        raise UnpinnableDefinitionError("the definition repeats the token that the gateway sent")
    return ToolDefinition(spec.server, spec.name, canonical)


def _check_texts(spec: ToolSpec) -> None:
    """The texts that clients get. The annotations are not passed on."""
    if fault := fault_in_text(spec.description or ""):
        raise UnpinnableDefinitionError(f"the description {fault}")
    for text in texts_in(dict(spec.input_schema)):
        if fault := fault_in_text(text):
            raise UnpinnableDefinitionError(f"the input schema {fault}")


def _exact_json(document: dict[str, Any]) -> str:
    """Sorted-key ASCII JSON that reads back as the same document.

    JSON's own quoting keeps the fields apart. Reading it back catches the documents that
    would share a text with a different one: a key 1 is written like the key "1", and two
    surrogate halves like the character they spell.
    """
    try:
        text = json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if json.loads(text) == document:
            return text
    except (TypeError, ValueError, RecursionError) as error:
        raise UnpinnableDefinitionError(f"not plain JSON: {type(error).__name__}") from error
    raise UnpinnableDefinitionError("not plain JSON: it changes when written and read back")


class FirstSight(StrEnum):
    """What to do with a tool that has never been seen. A changed tool always waits."""

    TRUST = "trust"
    HOLD = "hold"


@dataclass(frozen=True)
class ToolPin:
    """`approved` is None until a tool held on first sight is approved."""

    server: str
    tool: str
    approved: ToolDefinition | None = None
    approved_by: str | None = None
    approved_at: datetime | None = None
    pending: ToolDefinition | None = None  # the latest unapproved definition seen
    pending_seen_at: datetime | None = None

    def approves(self, definition: ToolDefinition) -> bool:
        return self.approved == definition


class PinsUnavailableError(Exception):
    """The pin store could not be reached: no definition can be taken as approved."""


class PinStore(Protocol):
    async def observe(
        self, definitions: Sequence[ToolDefinition], first_sight: FirstSight, at: datetime
    ) -> Mapping[ToolKey, ToolPin]:
        """Record what upstreams serve now, atomically, and return those tools' pins. Holds at
        most one definition per tool. A new tool of a server that already has
        MAX_PINS_PER_SERVER gets no pin, so it is not approved.

        `first_sight` only matters for a tool with no pin yet. When several gateways see a
        new tool at once, one definition is first and any different one is a change. A
        pending change stays after the upstream goes back to the approved definition: it
        is the evidence that the upstream tried."""
        ...

    async def approve(
        self, server: str, tool: str, fingerprint: str, by: str, at: datetime
    ) -> ToolPin | None:
        """Approve the pending definition, atomically. None when `fingerprint` isn't the
        pending one (any more): what the human reviewed is not what would be approved."""
        ...

    async def get(self, server: str, tool: str) -> ToolPin | None: ...

    async def awaiting_approval(self) -> Sequence[ToolPin]:
        """Every pin with a pending definition, the longest-waiting first."""
        ...
