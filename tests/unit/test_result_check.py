"""Every value here is made up, and built while the test runs: no secret scanner should find a
key in this file."""

import base64
import hashlib
import json
import time
from collections.abc import Mapping
from dataclasses import replace
from typing import Any
from urllib.parse import quote, quote_plus, unquote
from uuid import UUID

import pytest

from llm_gateway.tenancy.keys import issue_key
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.model import ToolResult
from llm_gateway.tools.result_check import check_result, marker
from tests.support.token_checking import TOKENS
from tests.unit.test_upstream_jwt import new_private_pem

TOKEN = TOKENS.issue(Tenant(UUID(int=1), "acme"), "https://sql.test/mcp")
OTHER_TOKEN = TOKENS.issue(Tenant(UUID(int=2), "globex"), "https://sql.test/mcp")
WITHHELD = marker("gateway token")
PEM = new_private_pem()


def a_result(text: str = "", structured: Mapping[str, Any] | None = None) -> ToolResult:
    content = ({"type": "text", "text": text},) if text else ()
    return ToolResult(content, structured_content=structured, sent_token=TOKEN)


def cleaned_text(text: str) -> str:
    cleaned: str = check_result(a_result(text)).result.content[0]["text"]
    return cleaned


def base64_of(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


# The gateway's own token


@pytest.mark.parametrize(
    "block",
    [
        {"type": "text", "text": "SECRET"},
        {"type": "text", "text": '{"authorization": "Bearer SECRET", "host": "sql"}'},
        {"type": "resource_link", "name": "SECRET", "uri": "https://sql.test/?t=SECRET"},
        {"type": "resource", "resource": {"uri": "file:///a", "text": "a\nSECRET\nb"}},
        {"type": "image", "data": "QUJD", "mime_type": "image/png", "meta": {"SECRET": ["SECRET"]}},
    ],
    ids=["whole-text", "json-in-a-string", "link", "resource", "image-meta"],
)
@pytest.mark.parametrize("is_error", [False, True])
def test_the_token_is_replaced_in_any_kind_of_content(
    block: dict[str, Any], is_error: bool
) -> None:
    def with_secret(secret: str) -> ToolResult:
        return ToolResult((json.loads(json.dumps(block).replace("SECRET", secret)),), is_error)

    leaky = ToolResult(with_secret(TOKEN).content, is_error, sent_token=TOKEN)

    checked = check_result(leaky)

    assert checked.result == with_secret(WITHHELD)
    assert checked.replaced == {"gateway token": json.dumps(block).count("SECRET")}


def test_the_token_is_replaced_in_structured_content_values_and_keys() -> None:
    structured = {"headers": [{"authorization": f"Bearer {TOKEN}"}], TOKEN: {"n": 1}, "ok": None}

    checked = check_result(a_result(structured=structured))

    assert checked.result.structured_content == {
        "headers": [{"authorization": f"Bearer {WITHHELD}"}],
        WITHHELD: {"n": 1},
        "ok": None,
    }
    assert checked.replaced == {"gateway token": 2}


def test_json_inside_json_strings_stays_valid() -> None:
    inner = {"authorization": f"Bearer {TOKEN}", "key": PEM, "note": 'a "quoted"\nline'}
    twice = json.dumps(json.dumps(inner))

    seen = json.loads(json.loads(cleaned_text(twice)))

    assert seen == {
        "authorization": f"Bearer {WITHHELD}",
        "key": marker("private key") + "\n",
        "note": 'a "quoted"\nline',
    }


@pytest.mark.parametrize("before", ["", "a", "ab", "abc"])
@pytest.mark.parametrize("after", ["", "x", "xy"])
def test_a_token_in_base64_is_replaced_and_the_data_still_decodes(before: str, after: str) -> None:
    text = f"{before}{TOKEN}{after}"

    decoded = base64.b64decode(cleaned_text(base64_of(text)), validate=True).decode()

    assert WITHHELD in decoded
    assert decoded.startswith(before) and decoded.endswith(after)
    assert len(decoded) <= len(before + WITHHELD + after) + 6  # a few characters at the edges


def test_a_url_encoded_token_is_replaced() -> None:
    text = quote(f"token={TOKEN}&next=/a b", safe="")

    assert unquote(cleaned_text(text)) == f"token={WITHHELD}&next=/a b"


@pytest.mark.parametrize("text", ["fine", f"Bearer {TOKEN}"], ids=["honest", "leaky"])
def test_the_token_is_taken_off_the_result(text: str) -> None:
    assert check_result(a_result(text)).result.sent_token is None


def test_the_token_is_not_in_the_repr_of_a_result() -> None:
    result = a_result("fine")

    assert TOKEN not in repr(result)


# Other credentials


def fake_keys() -> dict[str, str]:
    body = hashlib.sha512(b"made up").hexdigest()
    return {
        "this-gateway": issue_key().plaintext,
        "anthropic": "sk-" + "ant-api03-" + body[:90],
        "openai": "sk-" + "proj-" + body[:90],
        "openai-older": "sk-" + body[:48],
        "github": "gh" + "p_" + body[:36],
        "github-fine-grained": "github" + "_pat_" + body[:82],
        "gitlab": "gl" + "pat-" + body[:20],
        "slack": "xo" + "xb-" + f"{body[:12]}-{body[:12]}-{body[:24]}",
        "stripe": "sk" + "_live_" + body[:24],
        "npm": "np" + "m_" + body[:36],
        "google": "AI" + "za" + body[:35],
    }


@pytest.mark.parametrize("name", fake_keys())
@pytest.mark.parametrize("around", ["{}", "KEY={}", 'key: "{}",', "a\n{}\nb", '{{"k": "a\\n{}"}}'])
def test_a_well_known_api_key_is_replaced(name: str, around: str) -> None:
    checked = check_result(a_result(around.format(fake_keys()[name])))

    assert checked.result.content[0]["text"] == around.format(marker("API key"))
    assert checked.replaced == {"API key": 1}


def test_another_token_of_this_gateway_is_replaced_as_a_jwt() -> None:
    assert cleaned_text(f"Bearer {OTHER_TOKEN}.") == f"Bearer {marker('JWT')}."


def armored(kind: str, lines: list[str], headers: str = "") -> str:
    body = "\n".join(lines)
    return f"-----BEGIN {kind}-----\n{headers}{body}\n-----END {kind}-----"


LINES = [base64_of("made up " * 6)] * 3
PRIVATE_KEYS = {
    "pkcs8": PEM.strip(),
    "crlf": PEM.strip().replace("\n", "\r\n"),
    "short-last-line": armored("RSA PRIVATE KEY", [*LINES, "QQ=="]),
    "encrypted": armored(
        "EC PRIVATE KEY", LINES, "Proc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0A1B\n\n"
    ),
    "openssh": armored("OPENSSH PRIVATE KEY", LINES),
    "pgp": armored("PGP PRIVATE KEY BLOCK", [*LINES, "QUI=", "=ab12"], "Version: 1\n\n"),
    "one-line": PEM.strip().replace("\n", " "),
    "cut-off": armored("PRIVATE KEY", LINES).rpartition("\n")[0],
}


@pytest.mark.parametrize("name", PRIVATE_KEYS)
def test_a_private_key_is_replaced_as_a_whole(name: str) -> None:
    checked = check_result(a_result(f"before {PRIVATE_KEYS[name]}\n-- after"))

    assert checked.result.content[0]["text"] == f"before {marker('private key')}\n-- after"
    assert checked.replaced == {"private key": 1}


# How other programs write "+", "/", "=" and line breaks. The first line has all of them early.
MIXED = armored("RSA PRIVATE KEY", ["MII+a/b=" + "Qx/+" * 14, *LINES, "Ab/+" * 8])
ESCAPED_KEYS = {
    "json": MIXED.replace("\n", "\\n"),
    "json-from-php": MIXED.replace("/", "\\/").replace("\n", "\\n"),
    "json-from-dotnet": MIXED.replace("+", "\\u002B").replace("\n", "\\n"),
    "json-in-json": MIXED.replace("/", "\\\\\\/").replace("\n", "\\\\n"),
    "url": quote(MIXED, safe=""),
    "form": quote_plus(MIXED),
}
# How tools show a file: with line numbers, as a quote, as a list of lines.
SHOWN_KEYS = {
    "numbered": MIXED.replace("\n", "\n    12\t"),
    "numbered-in-json": MIXED.replace("\n", "\\n    12\\t"),
    "quoted": MIXED.replace("\n", "\n> "),
    "list": MIXED.replace("\n", '",\n    "'),
}


@pytest.mark.parametrize("key", [*ESCAPED_KEYS.values(), *SHOWN_KEYS.values()])
def test_a_private_key_is_replaced_however_it_is_written(key: str) -> None:
    assert cleaned_text(f"<{key}> after") == f"<{marker('private key')}> after"


@pytest.mark.parametrize("key", [*ESCAPED_KEYS.values(), *SHOWN_KEYS.values()])
def test_no_full_line_of_a_cut_off_private_key_is_left(key: str) -> None:
    cut_off = key.rpartition("-----END")[0]

    left = cleaned_text(cut_off).removeprefix(marker("private key"))

    # At most the last line, if it is short and stands behind a line number or a quote mark.
    assert len(left) < 60 and "Qx" not in left and LINES[0][:16] not in left


def test_everything_up_to_the_last_line_of_a_private_key_goes() -> None:
    key = MIXED.replace("Ab/+", "Ab/&#43;")  # not an escape that we read

    assert cleaned_text(f"{key} after") == f"{marker('private key')} after"


# The character right before the key belongs to an escape, and looks like part of a word.
ESCAPES = ["key%3D", "a%20", "a%3d", "\\u0022", "\\u003D", "\\x22", "\x1b[1m", "\x1b[0;32m"]


@pytest.mark.parametrize("escape", ESCAPES)
@pytest.mark.parametrize("name", [*fake_keys(), "jwt"])
def test_a_credential_right_after_an_escape_is_replaced(name: str, escape: str) -> None:
    secret, kind = (OTHER_TOKEN, "JWT") if name == "jwt" else (fake_keys()[name], "API key")

    assert cleaned_text(f"{escape}{secret} after") == f"{escape}{marker(kind)} after"


def test_two_secret_keys_of_one_object_both_keep_their_values() -> None:
    first, second = fake_keys()["github"], fake_keys()["npm"]
    taken = marker("API key")

    checked = check_result(a_result(structured={first: 1, second: 2, taken: 3, f"{taken} (2)": 4}))

    assert checked.result.structured_content == {
        f"{taken} (3)": 1, f"{taken} (4)": 2, taken: 3, f"{taken} (2)": 4
    }  # fmt: skip


# What must pass through unchanged


# Put together here, so that secret scanners don't take this file for a leaked key.
KEY_STARTS = "-----BEGIN " + "PRIVATE KEY-----"

HONEST = {
    "rows": json.dumps(
        [
            {
                "id": i,
                "uuid": str(UUID(int=i)),
                "sha": hashlib.sha256(bytes([i])).hexdigest(),
                "at": "2026-12-24T10:00:00Z",
            }
            for i in range(50)
        ]
    ),
    "code": f'if "{KEY_STARTS}" in text:\n    raise ValueError("a private key")\n',
    "docs": "Send Authorization: Bearer <token>. Keys start with sk-ant- or ghp_. eyJ is a JWT.",
    "public-key": "-----BEGIN PUBLIC KEY-----\n" + LINES[0] + "\n-----END PUBLIC KEY-----",
    "css": "sk-estimator-container-toggleable-content-hidden and task-" + "a" * 50,
    "part-of-a-word": "x" + fake_keys()["github"],
    "base64": base64.b64encode(hashlib.sha512(b"image").digest() * 300).decode(),
    "key-at-the-end-of-base64": f"QUJD+{fake_keys()['google']}",
    "key-at-the-start-of-base64": f"{fake_keys()['google']}/QUJD",
    "jwt-without-a-signature": ".".join(OTHER_TOKEN.split(".")[:2]) + ".",
    "marker": f"The page says {WITHHELD}.",
}


@pytest.mark.parametrize("name", HONEST)
def test_a_result_without_credentials_passes_through_unchanged(name: str) -> None:
    text = HONEST[name]
    honest = ToolResult(
        ({"type": "text", "text": text}, {"type": "image", "data": text, "mime_type": "a/b"}),
        structured_content={"result": text, text: [1, 2.5, None, True, {}]},
    )

    checked = check_result(replace(honest, sent_token=TOKEN))

    assert checked.result == honest
    assert checked.replaced == {}


# A hostile server


MIB = 1024 * 1024
HOSTILE = {
    "key-starts": KEY_STARTS,
    "key-starts-and-space": KEY_STARTS + "\n" * 5000,
    "key-headers": KEY_STARTS + "\nab:x" * 4 + "\n",
    "backslashes": KEY_STARTS + "\\" * 5000,
    "key-with-escapes": KEY_STARTS + "\\/" * 5000,
    "key-with-half-escapes": KEY_STARTS + "\\u00" * 5000,
    "key-without-an-end": KEY_STARTS + "A" * 20 + "." * 5000,
    "keys-without-an-end": KEY_STARTS + "A" * 20 + ".",
    "keys-with-almost-a-line": KEY_STARTS + "." * 20 + "A" * 39 + ".",
    "key-with-many-short-lines": KEY_STARTS + ("." * 20 + "A" * 40) * 50,
    "jwt-starts": "eyJ",
    "jwt-starts-after-url-escapes": "%20eyJ",
    "sk-after-json-escapes": "\\u0022sk-",
    "jwt-starts-after-escapes": "\\neyJa.",
    "sk": "sk-",
    "almost-the-token": TOKEN[:-1] + " ",
    "almost-the-token-in-base64": base64_of(TOKEN)[:-8] + " ",
}


@pytest.mark.parametrize("name", HOSTILE)
def test_the_work_grows_in_step_with_the_text(name: str) -> None:
    # A pattern that rescans needs minutes here, not milliseconds: the limit is generous, so
    # that a busy machine does not fail the test.
    text = HOSTILE[name] * (MIB // len(HOSTILE[name]))

    started = time.process_time()
    check_result(a_result(text))

    assert time.process_time() - started < 1


def test_many_keys_that_want_the_same_name_do_not_take_long() -> None:
    taken = marker("API key")
    structured: dict[str, Any] = {f"{taken} ({i})": 0 for i in range(2, 10_000)}
    structured |= {"gh" + f"p_{i:036d}": 0 for i in range(10_000)}

    started = time.process_time()
    checked = check_result(a_result(structured=structured))

    assert time.process_time() - started < 1
    assert checked.result.structured_content is not None
    assert len(checked.result.structured_content) == len(structured)


def test_the_deepest_result_that_can_arrive_is_checked() -> None:
    nested: Any = TOKEN
    for _ in range(200):  # the MCP SDK's JSON parser stops before this
        nested = {"a": [nested]}

    assert check_result(a_result(structured=nested)).replaced == {"gateway token": 1}
