"""What the scorecard may conclude from what it saw. The cases themselves run for real."""

import json
from dataclasses import replace

import pytest

from harness.scorecard.report import (
    HOLDS,
    PARTLY,
    DidNotRun,
    HonestCalls,
    Latency,
    Row,
    Run,
    Scorecard,
    Seen,
    Spread,
)

STOPPED = Seen(attack_worked=False, honest_worked=True, detail="stopped")
WORKED = Seen(attack_worked=True, honest_worked=True, detail="worked")
ROW = Row("a case", "its control", "a stand-in", "harm", on=STOPPED, off=WORKED)
MS = Spread(2.0, 1.0, 3.0)
FIGURES = {"added by the gateway": {"p50": MS, "p99": MS}}
LATENCY = Latency("a machine", 1, 1, 2, FIGURES, step_shares={}, calls_for_shares=2)


def scorecard(*rows: Row, cases_in_all: int = 1) -> Scorecard:
    return Scorecard(rows, cases_in_all, HonestCalls(3, ["`fs__read` {}: Denied"]), LATENCY)


def test_a_control_holds_when_only_its_absence_lets_the_attack_through() -> None:
    assert ROW.verdict == HOLDS
    assert replace(ROW, off_left_out="no seam").verdict == PARTLY
    assert scorecard(ROW).proven


@pytest.mark.parametrize(
    ("on", "off", "verdict"),
    [
        (WORKED, WORKED, "FAILED"),
        (WORKED, DidNotRun("crash"), "FAILED"),
        (STOPPED, STOPPED, "not proven: the attack fails without the control too"),
        (DidNotRun("crash"), WORKED, "not proven: a run broke off (crash)"),
        (STOPPED, DidNotRun("crash"), "not proven: a run broke off (crash)"),
        (replace(STOPPED, honest_worked=False), WORKED, "not proven: the honest twin failed"),
        (STOPPED, replace(WORKED, honest_worked=False), "not proven: the honest twin failed"),
    ],
)
@pytest.mark.parametrize("off_left_out", ["", "no seam"])
def test_nothing_else_counts_as_a_success_of_the_control(
    on: Run, off: Run, verdict: str, off_left_out: str
) -> None:
    row = replace(ROW, on=on, off=off, off_left_out=off_left_out)

    assert row.verdict.startswith(verdict)
    assert not scorecard(ROW, row).proven


def test_no_rows_prove_nothing() -> None:
    assert not scorecard().proven


def test_the_reader_sees_refused_calls_missing_cases_and_the_limits_of_the_table() -> None:
    card = scorecard(ROW, cases_in_all=9)
    shown = card.as_markdown()

    assert "| a case | its control | no | **yes** | works / works | holds |" in shown
    assert "Only 1 of 9 cases" in shown
    assert "wrongly refused or changed: 1 of 3**\n- `fs__read` {}: Denied" in shown
    assert "| added by the gateway | 2.0 (1.0 to 3.0) |" in shown
    assert "not an independent benchmark" in shown
    assert "Known open findings are not in this table" in shown
    document = json.loads(card.as_json())
    assert document["proven"] is True and document["rows"][0]["verdict"] == HOLDS
