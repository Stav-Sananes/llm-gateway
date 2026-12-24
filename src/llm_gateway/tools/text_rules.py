"""What a server may write into the names and texts that clients show to a model.

A text that breaks a rule is refused, not cleaned: the client would then see something that
neither the server wrote nor a person approved. These rules find text that can't be seen or
is too long to read. They don't find a harmful instruction written in plain words.
"""

import re
from collections.abc import Iterator
from typing import Any

# The MCP specification (2026-07-28, server/tools, "Tool Names") recommends this length and
# these characters. The limit is for `server__tool`, because that is the name clients get.
MAX_NAME_CHARS = 128
_NAME = re.compile(r"[A-Za-z0-9_.-]+")

# A choice, not a measurement: several pages, and a person has to read all of it.
MAX_TEXT_CHARS = 16 * 1024

# Characters that show nothing themselves. No text needs these: controls (not tab and line
# breaks), direction overrides and isolates, fillers, tag letters, halves of a character.
_NEVER = re.compile(
    "[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\u00ad\u115f\u1160\u17b4\u17b5\u202a-\u202e"
    "\u2060-\u206f\u3164\ufeff\uffa0\ufff0-\ufffb\U0001bca0-\U0001bca3\U0001d173-\U0001d17a"
    "\U000e0000-\U000e00ff\U000e01f0-\U000e0fff\ud800-\udfff]"
)
# These do have a use: they join, split or restyle the characters next to them.
_JOINERS = "\u034f\u180b-\u180f\u200b-\u200d\ufe00-\ufe0d\U000e0100-\U000e01ef"
_STYLES = "\ufe0e\ufe0f"  # as text or as emoji
_MARKS = "\u061c\u200e\u200f"  # the direction of the characters next to them
_INVISIBLE = f"{_JOINERS}{_STYLES}{_MARKS}"
# So each must be where it has that use. Elsewhere, and in rows, they can spell hidden text.
_MISPLACED = re.compile(
    f"(?<![^\x00-\x7f])[{_JOINERS}](?![^\x00-\x7f])"  # English needs no joiners
    f"|(?<![0-9#*\x80-\U0010ffff])[{_STYLES}]"  # digits, # and * are keycap emoji
    f"|(?<=[{_JOINERS}{_MARKS}])[{_INVISIBLE}]"
    f"|(?<=[{_STYLES}])[{_JOINERS}{_STYLES}](?<!\u200d)"  # an emoji style, then a joiner
)
_MARK = re.compile(f"[{_MARKS}]")
_RIGHT_TO_LEFT = re.compile(
    "[\u0590-\u061b\u061d-\u08ff\ufb1d-\ufdff\ufe70-\ufefc\U00010800-\U00010fff"
    "\U0001e800-\U0001efff]"
)
# The flags of England, Scotland and Wales: the only emoji spelled with tag letters.
_TAGGED_FLAG = re.compile(
    "\U0001f3f4\U000e0067\U000e0062(?:\U000e0065\U000e006e\U000e0067"
    "|\U000e0073\U000e0063\U000e0074|\U000e0077\U000e006c\U000e0073)\U000e007f"
)


def fault_in_name(name: str, shown_as: str) -> str | None:
    """What is wrong, without quoting the server. Look-alike letters are not ASCII."""
    if not _NAME.fullmatch(name):
        return "the name is empty or has characters other than A-Z, a-z, 0-9, '_', '-' and '.'"
    if len(shown_as) > MAX_NAME_CHARS:
        return f"the name with its server has {len(shown_as)} characters, over {MAX_NAME_CHARS}"
    return None


def fault_in_text(text: str) -> str | None:
    """What is wrong, without quoting the server."""
    if len(text) > MAX_TEXT_CHARS:
        return f"has {len(text)} characters, over {MAX_TEXT_CHARS}"
    hidden = _hidden_character(text)
    return f"has the hidden character U+{ord(hidden):04X}" if hidden else None


def texts_in(document: Any) -> Iterator[str]:
    """Every key and every string value, at any depth."""
    waiting = [document]
    while waiting:
        item = waiting.pop()
        if isinstance(item, str):
            yield item
        elif isinstance(item, dict):
            waiting.extend(item.keys())
            waiting.extend(item.values())
        elif isinstance(item, list | tuple):
            waiting.extend(item)


def _hidden_character(text: str) -> str | None:
    text = _TAGGED_FLAG.sub("\U0001f3f4", text)
    found = _NEVER.search(text) or _MISPLACED.search(text)
    if found is None and not _RIGHT_TO_LEFT.search(text):
        found = _MARK.search(text)
    return found.group() if found else None
