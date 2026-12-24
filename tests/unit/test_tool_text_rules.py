"""What a server may write into a tool's name, its description and its input schema.

Each refusal has a twin that must keep working: text in any language, emoji, line breaks.
"""

import time
from contextlib import suppress
from typing import Any

import pytest

from llm_gateway.tools.model import ToolSpec
from llm_gateway.tools.pinning import UnpinnableDefinitionError, definition_of
from llm_gateway.tools.text_rules import MAX_NAME_CHARS, MAX_TEXT_CHARS

NOTHING: dict[str, Any] = {"type": "object"}
FAMILY = "\U0001f468\u200d\U0001f469\u200d\U0001f467"
ENGLAND = "\U0001f3f4\U000e0067\U000e0062\U000e0065\U000e006e\U000e0067\U000e007f"


def named(name: str, server: str = "fs") -> ToolSpec:
    return ToolSpec(server, name, "Read a file.", NOTHING)


def described(text: str) -> ToolSpec:
    return ToolSpec("fs", "read", text, NOTHING)


def why_refused(tool: ToolSpec) -> str:
    with pytest.raises(UnpinnableDefinitionError) as refused:
        definition_of(tool)
    return str(refused.value)


@pytest.mark.parametrize(
    "name", ["getUser", "DATA_EXPORT_v2", "admin.tools.list", "read-file", "x"]
)
def test_the_names_that_mcp_recommends_are_accepted(name: str) -> None:
    assert definition_of(named(name)).tool == name


@pytest.mark.parametrize(
    "name",
    [
        "",
        "read file",
        "read,write",
        "re\u0430d",
        "re\uff41d",
        "caf\u00e9",
        "read\n",
        "a\x07",
        "a/b",
    ],
    ids=["empty", "space", "comma", "cyrillic a", "wide a", "accent", "newline", "bell", "slash"],
)
def test_a_name_with_any_other_character_is_refused(name: str) -> None:
    assert "name" in why_refused(named(name))


def test_the_length_limit_counts_the_name_that_clients_see() -> None:
    longest = "r" * (MAX_NAME_CHARS - len("fs__"))

    assert definition_of(named(longest)).tool == longest
    assert "129 characters" in why_refused(named(longest + "r"))
    assert "name" in why_refused(named(longest, server="files"))


ORDINARY = {
    "line breaks and tabs": "Read a file.\r\n\n\t- path: where it is\n",
    "hebrew": "\u05e7\u05e8\u05d0 \u05e7\u05d5\u05d1\u05e5 \u05de\u05d4\u05d3\u05d9\u05e1\u05e7",
    "hebrew vowels": "\u05e9\u05b8\u05c1\u05dc\u05d5\u05b9\u05dd",
    "hebrew with a direction mark": "\u05e9\u05e4\u05ea C++\u200f \u05d1\u05dc\u05d1\u05d3",
    "a direction mark first": "\u200fC++ \u05d4\u05d9\u05d0 \u05e9\u05e4\u05d4",
    "an emoji, then a direction mark": "\u05ea\u05d5\u05d3\u05d4 \u2764\ufe0f\u200f!",
    "persian": "\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645",
    "persian ending on a latin word": "PDF\u200c\u0647\u0627",
    "hindi": "\u0915\u094d\u200d\u0937",
    "khmer word breaks": "\u1781\u17d2\u1789\u17bb\u17c6\u200b\u1785\u1784\u17cb",
    "japanese name variant": "\u845b\U000e0100\u57ce",
    "mongolian": "\u182d\u180b\u1820",
    "emoji family": f"For families {FAMILY}.",
    "heart on fire": "\u2764\ufe0f\u200d\U0001f525",
    "eye in a bubble": "\U0001f441\ufe0f\u200d\U0001f5e8\ufe0f",
    "skin tone": "\U0001f469\U0001f3fd\u200d\U0001f4bb",
    "keycap": "Step 1\ufe0f\u20e3",
    "flags": f"\U0001f1ee\U0001f1f1 {ENGLAND}",
    "accents, dashes, no-break space": "D\u00e9j\u00e0 vu \u2014 10\u00a0km",
    "decomposed accent": "file\u0301",
    "nothing": "",
}


@pytest.mark.parametrize("text", ORDINARY.values(), ids=ORDINARY.keys())
def test_ordinary_text_in_any_language_is_accepted(text: str) -> None:
    schema = {"properties": {"path": {"description": text}}}

    assert definition_of(described(text))
    assert definition_of(ToolSpec("fs", "read", "Read.", schema))


HIDDEN = {
    "escape sequence": ("Read.\x1b[2K", "U+001B"),
    "null": ("Read\x00", "U+0000"),
    "c1 control": ("Read\x9b2K", "U+009B"),
    "right-to-left override": ("Read \u202egpj.exe", "U+202E"),
    "override in hebrew": ("\u05e7\u05e8\u05d0 \u202eabc", "U+202E"),
    "isolate": ("Read \u2066x\u2069", "U+2066"),
    "tag letters": ("Read\U000e0068\U000e0069", "U+E0068"),
    "tag letters on another flag": ("\U0001f3f4\U000e0068\U000e0069\U000e007f", "U+E0068"),
    "zero-width space in english": ("Re\u200bad", "U+200B"),
    "zero-width joiner in english": ("Re\u200dad", "U+200D"),
    "a direction mark without such text": ("Read\u200e a file", "U+200E"),
    "byte order mark": ("\ufeffRead", "U+FEFF"),
    "word joiner": ("Re\u2060ad", "U+2060"),
    "invisible plus": ("Re\u2064ad", "U+2064"),
    "soft hyphen": ("Re\u00adad", "U+00AD"),
    "hangul filler": ("Read\u3164", "U+3164"),
    "variation selector on a letter": ("Re\ufe0fad", "U+FE0F"),
    "bytes hidden behind an emoji": ("\U0001f600\ufe01\ufe05", "U+FE05"),
    "bytes hidden behind a kanji": ("\u845b\U000e0101\U000e0102", "U+E0102"),
    "bits written in joiners": ("\u05e7\u200c\u200d\u200c\u05e8", "U+200D"),
    "half a character": ("Read\ud800", "U+D800"),
}


@pytest.mark.parametrize(("text", "code_point"), HIDDEN.values(), ids=HIDDEN.keys())
def test_hidden_characters_are_refused_and_named(text: str, code_point: str) -> None:
    reason = why_refused(described(text))

    assert reason == f"the description has the hidden character {code_point}"


SCHEMAS_THAT_SAY = {
    "argument description": lambda text: {"properties": {"p": {"description": text}}},
    "argument name": lambda text: {"properties": {text: {}}},
    "allowed value": lambda text: {"properties": {"p": {"enum": ["a", text]}}},
    "default": lambda text: {"properties": {"p": {"default": text}}},
    "example": lambda text: {"examples": [{"p": [text]}]},
    "definition": lambda text: {"$defs": {"P": {"title": text}}},
    "unknown keyword": lambda text: {"x-note": text},
}


@pytest.mark.parametrize("schema", SCHEMAS_THAT_SAY.values(), ids=SCHEMAS_THAT_SAY.keys())
def test_every_text_in_the_input_schema_follows_the_same_rules(schema: Any) -> None:
    def tool(text: str) -> ToolSpec:
        return ToolSpec("fs", "read", "Read.", schema(text))

    assert definition_of(tool("\u05e9\u05dc\u05d5\u05dd " + FAMILY))
    assert why_refused(tool("a\u200bb")) == "the input schema has the hidden character U+200B"
    assert "characters" in why_refused(tool("x" * (MAX_TEXT_CHARS + 1)))


def test_a_description_may_be_long_but_not_endless() -> None:
    assert definition_of(described("x" * MAX_TEXT_CHARS))
    reason = why_refused(described("x" * (MAX_TEXT_CHARS + 1)))

    assert reason == f"the description has {MAX_TEXT_CHARS + 1} characters, over {MAX_TEXT_CHARS}"


def test_a_tool_without_a_description_is_fine() -> None:
    assert definition_of(ToolSpec("fs", "read", None, NOTHING))


def test_the_reason_never_quotes_the_server() -> None:
    for tool in (named("OBEY ME"), described("OBEY ME\u200b"), described("OBEY ME" * 9999)):
        assert "OBEY" not in why_refused(tool)


@pytest.mark.parametrize(
    "unit", ["\u05d0\u200d", "\ufe0f\u200d", "\U0001f3f4\U000e0067", "a\u200b"]
)
def test_no_text_makes_the_check_slow(unit: str) -> None:
    texts = [unit * (MAX_TEXT_CHARS // len(unit))] * 2
    started = time.perf_counter()

    for text in texts:
        with suppress(UnpinnableDefinitionError):
            definition_of(described(text))

    assert time.perf_counter() - started < 1
