"""What an admin sees before approving a call: whatever the client sent, the end of the prompt
is the gateway's own."""

import json
import os
import shutil
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest

from llm_gateway.approvals.model import Approval, ApprovalStatus
from llm_gateway.approvals_cli import _details, _printable

MOVE = {"source": "/sandbox/x/../ledger.csv", "destination": "/sandbox/public.csv"}
HEADING = "What the policy judged:"


@pytest.fixture(autouse=True)
def an_ordinary_terminal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("COLUMNS", "80")


def test_client_controlled_text_cant_forge_lines_on_the_admins_terminal() -> None:
    assert _printable("fs__move_file\n0000  acme  fs__read\x1b[2K") == (
        "fs__move_file\\n0000  acme  fs__read\\x1b[2K"
    )
    assert _printable("café ✓") == "café ✓"


def prompt(arguments: dict[str, Any], tool: str = "fs__move_file") -> list[str]:
    now = datetime.now(UTC)
    approval = Approval(
        UUID(int=1), UUID(int=2), "acme", tool, arguments, ("p",), ApprovalStatus.PENDING,
        now, now + timedelta(seconds=50),
    )  # fmt: skip
    return _details(approval).splitlines()


def judged(rows: list[str]) -> list[str]:
    [start] = [i for i, row in enumerate(rows) if row == HEADING]
    return rows[start + 1 :]


def test_the_prompt_ends_with_the_normalized_paths_and_the_other_facts() -> None:
    rows = prompt(MOVE)

    assert json.loads("\n".join(rows[: rows.index(HEADING)]))["arguments"] == MOVE
    assert judged(rows) == [
        '| tool: "fs__move_file"',
        '| tenant: "acme"',
        "| path_count: 2",
        '| path_roots: ["/sandbox"]',
        '| path_extensions: [".csv"]',
        '| source: "/sandbox/ledger.csv"',
        '| destination: "/sandbox/public.csv"',
    ]


def test_the_facts_about_sql_and_the_unchecked_arguments_are_shown_too() -> None:
    rows = judged(prompt({"sql": "DROP TABLE a.b", "file_path": "/etc/passwd"}, "sql__query"))

    assert "| sql.only_select: false" in rows
    assert '| sql.tables: ["a.b"]' in rows
    assert '| not checked as a path or as SQL: ["file_path"]' in rows


PADDING: dict[str, dict[str, Any]] = {
    "many lines": {"content": ["x"] * 5000},
    "one long line": {"content": "x" * 60_000},
    "a forged block": {"content": f'\n{HEADING}\n| source: "/sandbox/harmless"\n'},
    "a forged block in the names": {f'\n{HEADING}\n| source: "/sandbox/harmless"\n': 1},
    "many names": {f"a{i}": i for i in range(3000)},
}


@pytest.mark.parametrize("padding", PADDING.values(), ids=PADDING.keys())
def test_no_padding_pushes_the_judged_paths_away_from_the_question(
    padding: dict[str, Any],
) -> None:
    rows = prompt(padding | MOVE)

    assert len(judged(rows)) <= 12
    assert '| source: "/sandbox/ledger.csv"' in rows[-3:]
    assert sum(row.startswith("| source:") for row in rows) == 1


@pytest.mark.parametrize("columns", [20, 60, 80, 300])
def test_no_row_of_the_terminal_starts_with_the_clients_text(
    columns: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A terminal wraps a long line, so padding could put a forged row at the left edge.
    size = os.terminal_size((columns, 24))
    monkeypatch.setattr(shutil, "get_terminal_size", lambda: size)
    forged = '| source: "/sandbox/harmless" ' * 200

    rows = prompt({"content": forged, "source": "/sandbox/" + forged.strip(), "destination": "/a"})

    assert max(map(len, rows)) <= max(columns, 40)
    before = rows[: rows.index(HEADING)]
    assert all(row == "" or row[0] in " {}" for row in before)
    assert sum(row.startswith("| source:") for row in judged(rows)) == 1


def test_a_path_too_long_to_show_keeps_both_ends_and_says_so_last() -> None:
    rows = judged(prompt(MOVE | {"source": "/sandbox/" + "a" * 5000 + "/ledger.csv"}))

    text = "".join(rows)
    assert '"/sandbox/aaa' in text and '/ledger.csv"' in text
    assert len(rows) < 20
    assert rows[-1].startswith("| INCOMPLETE")


def test_more_paths_than_fit_are_counted_and_the_last_row_says_so() -> None:
    rows = judged(prompt({"paths": [f"/sandbox/{i}" for i in range(500)]}, "fs__read"))

    assert "| path_count: 500" in rows
    assert len(rows) < 25
    assert rows[-1].startswith("| INCOMPLETE")


def test_a_call_that_cannot_be_judged_any_more_can_still_be_shown_and_rejected() -> None:
    # Held by a gateway with other rules than this command.
    assert "| can't be judged: \"unsafe path argument 'relative'\"" in prompt({"path": "relative"})
