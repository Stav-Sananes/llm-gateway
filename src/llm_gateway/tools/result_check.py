"""Takes credentials out of a tool's result before the client sees it.

Two parts. The token that the gateway sent with this call is known, so it is found by exact
match. Other credentials are found by formats that are unlikely to appear by accident.

This is for servers that leak by mistake. It does not find prompt injection, and a server that
wants to pass on a secret only has to disguise it, for example by reversing it.

The text comes from the server, up to the result limit. Every pattern reads it in linear time:
its repeats are possessive (`++`: they never give back what they took), and a match can't start
in the middle of a run of characters that an earlier attempt has already read.
"""

import base64
import re
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, replace
from typing import Any

from llm_gateway.tools.model import ToolResult

_OURS = "gateway token"  # the one sent with this call

_WORD = r"[A-Za-z0-9_-]"
# As they are, and as they are escaped in JSON (PHP writes "\/", .NET writes "\u002B"), in JSON
# that is itself a string, and in URLs.
_SPACE = r"(?: |\+|%20)"
_LINE_BREAK = r"(?:\s|\\++[nrt]|%0[AaDd])"
_BASE64 = r"(?:[A-Za-z0-9+/=]|\\++(?:/|u00(?:2[BbFf]|3[Dd]))|%(?:2[BbFf]|3[Dd]))"
# Before a line of a key: a line number, a quote mark. Only if a long line follows, because code
# and documentation that name the first line of a key go on with ordinary words.
_MARGIN = rf"[^-]{{0,20}}?(?={_BASE64}{{40}})"

# What can stand right before a credential although it looks like a part of a word: the end of
# an escape in a URL, in JSON or in code, or of a terminal color.
_ESCAPES = (
    r"\\[nrt]",
    r"[%x][0-9A-Fa-f]{2}",
    r"\\u[0-9A-Fa-f]{4}",
    r"[\[;][0-9]m",
    r"[\[;][0-9]{2}m",
)


def _starting_with(prefix: str, rest: str) -> re.Pattern[str]:
    """`prefix`, not in the middle of a word, then `rest`. The prefix comes first in the pattern
    because `re` skips quickly to a literal start, and slowly to a look-behind."""
    after_escape = "|".join(rf"(?<={escape}{prefix})" for escape in _ESCAPES)
    return re.compile(rf"{prefix}(?:(?<!{_WORD}{prefix})|{after_escape}){rest}")


_FORMATS = (
    # Needs key material after the first line, so that code which only names that line stays.
    # The last line may be missing: a key that was cut off is replaced as far as it goes. If it is
    # there, everything up to it goes, also what we can't read. No "-" can come in between.
    (
        "private key",
        re.compile(
            rf"-----BEGIN{_SPACE}(?:[A-Z0-9]{{1,12}}{_SPACE}){{0,2}}PRIVATE{_SPACE}KEY"
            rf"(?:{_SPACE}BLOCK)?-----"
            rf"(?:{_LINE_BREAK}*+[A-Za-z-]{{2,20}}+:[^\r\n\\]{{0,100}}+){{0,4}}+"  # Proc-Type: …
            rf"(?:(?:{_LINE_BREAK}*+|{_MARGIN}){_BASE64}{{16,}}+)++"
            rf"(?:[^-]*+-----END{_SPACE}(?:[A-Z0-9]{{1,12}}{_SPACE}){{0,2}}PRIVATE{_SPACE}KEY"
            rf"(?:{_SPACE}BLOCK)?-----)?"
        ),
    ),
    ("JWT", _starting_with("eyJ", rf"{_WORD}++\.eyJ{_WORD}++\.{_WORD}{{16,}}+")),
    ("API key", _starting_with("gw_", rf"[0-9a-f]{{8}}_{_WORD}{{43}}")),  # this gateway
    ("API key", _starting_with("sk-ant-", rf"{_WORD}{{32,}}+")),  # Anthropic
    ("API key", _starting_with("sk-", rf"(?:proj|svcacct|admin)-{_WORD}{{32,}}+")),  # OpenAI
    ("API key", _starting_with("sk-", r"[A-Za-z0-9]{40,}+")),  # OpenAI, older
    ("API key", _starting_with("gh[oprsu]_", r"[A-Za-z0-9]{36,}+")),  # GitHub
    ("API key", _starting_with("github_pat_", r"[A-Za-z0-9_]{50,}+")),
    ("API key", _starting_with("glpat-", rf"{_WORD}{{20,}}+")),  # GitLab
    ("API key", _starting_with("xox[abeoprs]-", r"[A-Za-z0-9-]{24,}+")),  # Slack
    ("API key", _starting_with("[rs]k_(?:live|test)_", r"[A-Za-z0-9]{24,}+")),  # Stripe
    ("API key", _starting_with("npm_", r"[A-Za-z0-9]{36}")),
    # Google. No "_" or "-" in the prefix, so it must also not sit inside base64 data.
    ("API key", _starting_with("AIza", rf"(?<![+/]AIza){_WORD}{{35}}(?![A-Za-z0-9+/=_-])")),
)
_SHORTEST = 24  # no format above matches less


@dataclass(frozen=True)
class CheckedResult:
    result: ToolResult  # what the client may see
    replaced: Mapping[str, int]  # how many values of each kind were taken out


def check_result(result: ToolResult) -> CheckedResult:
    """The result without credentials. It is equal to the original if there were none."""
    cleaner = _Cleaner(result.sent_token)
    cleaned = replace(
        result,
        content=tuple(cleaner.clean(result.content)),
        structured_content=cleaner.clean(result.structured_content),
        sent_token=None,
    )
    if not cleaner.replaced:
        cleaned = replace(result, sent_token=None)
    return CheckedResult(cleaned, dict(cleaner.replaced))


def repeats_token(text: str, token: str) -> bool:
    """Whether the text holds this token, in one of the forms that are found in a result."""
    return any(form in text for form, _ in _forms(token))


def marker(kind: str) -> str:
    """What stands in for a value. It holds nothing that JSON would have to escape, so JSON
    inside a string stays valid. A server can write the same text: see design note 08."""
    return f"[{kind} withheld by llm-gateway]"


class _Cleaner:
    def __init__(self, sent_token: str | None) -> None:
        self.replaced: Counter[str] = Counter()
        self._token_forms = dict(_forms(sent_token)) if sent_token else {}

    def clean(self, value: Any) -> Any:
        if isinstance(value, str):
            return self._clean_text(value)
        if isinstance(value, Mapping):
            return self._clean_mapping(value)
        if isinstance(value, list | tuple):
            return [self.clean(item) for item in value]
        return value

    def _clean_mapping(self, value: Mapping[str, Any]) -> dict[str, Any]:
        cleaned: dict[str, Any] = {}
        copies: Counter[str] = Counter()
        for key, item in value.items():
            name = new_name = self._clean_text(key)
            # Two secret keys can get the same name. Neither may push out the other's value.
            while new_name != key and (new_name in value or new_name in cleaned):
                copies[name] += 1
                new_name = f"{name} ({copies[name] + 1})"
            cleaned[new_name] = self.clean(item)
        return cleaned

    def _clean_text(self, text: str) -> str:
        if len(text) < _SHORTEST:
            return text
        for form, stand_in in self._token_forms.items():
            if found := text.count(form):
                self.replaced[_OURS] += found
                text = text.replace(form, stand_in)
        for kind, pattern in _FORMATS:
            text, found = pattern.subn(marker(kind), text)
            if found:
                self.replaced[kind] += found
        return text


def _forms(token: str) -> Iterator[tuple[str, str]]:
    """How the token can appear, each with what replaces it.

    As it is, which is also its URL encoding: a JWT has no character that needs one. And in
    base64, where it looks different at each of three positions, depending on the length of
    the text before it. There only whole groups of four characters are replaced, by base64 of
    the marker, so the data still decodes. At most two characters of the token stay at each
    end. (The two base64 alphabets give the same text here: ASCII letters, digits, "-", "_"
    and "." never produce the characters in which they differ.)
    """
    yield token, marker(_OURS)
    stand_in = marker(_OURS)
    stand_in += " " * (-len(stand_in) % 3)
    for start in range(3):
        whole_groups = token[start : start + (len(token) - start) // 3 * 3]
        yield _base64(whole_groups), _base64(stand_in)


def _base64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()
