"""The MCP aggregator's vocabulary, independent of the MCP SDK's types."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

# Clients see every upstream tool as `<server>__<tool>`.
SEPARATOR = "__"
# The rest of a longer list is ignored: an upstream must not choose how much work it makes.
MAX_TOOLS_PER_SERVER = 256


@dataclass(frozen=True)
class ToolSpec:
    server: str
    name: str
    description: str | None
    input_schema: Mapping[str, Any]
    annotations: Mapping[str, Any] | None = None  # the server's own hints, not passed on
    # As in ToolResult: only so that the definition can be searched for it.
    sent_token: str | None = field(default=None, repr=False, compare=False)

    @property
    def qualified_name(self) -> str:
        return f"{self.server}{SEPARATOR}{self.name}"


@dataclass(frozen=True)
class ToolResult:
    """An MCP tool result as plain data: content blocks as dicts, in MCP's wire shape."""

    content: Sequence[Mapping[str, Any]]
    is_error: bool = False
    structured_content: Mapping[str, Any] | None = field(default=None)
    # The token that went to the server with this call, so that the result can be searched for
    # it. Never for the client: check_result() takes it off. Not in repr(), so not in a log,
    # and not part of what the server said, so two equal answers stay equal.
    sent_token: str | None = field(default=None, repr=False, compare=False)
    from_gateway: bool = False  # no part of it was written by a server: only `error` says so

    @classmethod
    def error(cls, message: str) -> "ToolResult":
        """The gateway's own answer. Not for a server's error, which could then pose as ours."""
        return cls(({"type": "text", "text": message},), is_error=True, from_gateway=True)


class UnknownToolError(Exception):
    """The name doesn't follow `server__tool`, or names no configured server."""


class UpstreamUnavailableError(Exception):
    """The call was never sent to the upstream MCP server, so it did not run."""


class OutcomeUnknownError(Exception):
    """The call was sent, or may have been, and no usable answer came back: it may have run."""


class ArgumentsTooLargeError(Exception):
    """A call's arguments are over the size the gateway will judge."""


@dataclass(frozen=True)
class ToolLimits:
    # Deriving policy facts (parsing SQL) costs time in proportion to the arguments' size,
    # so oversized arguments are refused before any policy runs.
    max_argument_bytes: int = 64 * 1024
    # An upstream result over this is withheld from the client (and still fingerprinted).
    max_result_bytes: int = 1024 * 1024
    # The client is answered this soon after it asked, whatever its call is doing: it stops
    # listening a little later (60 s in the TypeScript MCP SDK).
    answer_within_s: float = 55.0
    # Of that, what a held call keeps for itself: it is approved before then, or not at all.
    held_call_s: float = 5.0


def is_valid_server_name(name: str) -> bool:
    """A server name must survive the round trip through `server__tool`: with a trailing
    "_", `a_` + `__` + `query` reads back as server `a`, tool `_query`."""
    return bool(name) and SEPARATOR not in name and not name.endswith("_")


def split_qualified_name(qualified_name: str) -> tuple[str, str]:
    server, separator, tool = qualified_name.partition(SEPARATOR)
    if not separator or not server or not tool:
        raise UnknownToolError(
            f"tool names look like server{SEPARATOR}tool, got {qualified_name!r}"
        )
    return server, tool
