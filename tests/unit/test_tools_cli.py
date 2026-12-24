import shlex
from datetime import UTC, datetime

import pytest

from llm_gateway.tools.model import ToolSpec
from llm_gateway.tools.pinning import ToolDefinition, ToolPin, definition_of
from llm_gateway.tools_cli import _difference, _shown_name


def test_a_tools_name_shows_look_alike_letters_and_cannot_forge_a_line() -> None:
    assert _shown_name(ToolPin("fs", "re\u0430d")) == "fs__re\\u0430d"
    assert _shown_name(ToolPin("fs", "a\n\x1b[2K")) == "fs__a\\n\\u001b[2K"


@pytest.mark.parametrize("tool", ["read", "x'; touch owned; '", "$(touch owned)", 'a"`b`', "a b"])
def test_the_command_to_copy_is_one_harmless_command_whatever_the_server_named_its_tool(
    tool: str,
) -> None:
    # Such names are refused now, but an older release may have stored one.
    canonical = definition_of(ToolSpec("fs", "read", "Read a file.", {})).canonical
    waiting = ToolDefinition("fs", tool, canonical)
    pin = ToolPin("fs", tool, pending=waiting, pending_seen_at=datetime.now(UTC))
    name = _shown_name(pin)

    command = _difference(name, pin).splitlines()[-1]

    lexer = shlex.shlex(command, posix=True, punctuation_chars=True)  # as a shell splits it
    lexer.whitespace_split = True
    assert list(lexer) == ["llm-gateway", "tools", "approve", name, waiting.fingerprint]
