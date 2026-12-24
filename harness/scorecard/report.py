"""The results, what they prove, and how they are written down."""

import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass

IS_NOT = """\
What this is not:
- Our own cases against our own gateway, not an independent benchmark.
- Not a test of a language model. No model takes part.
- No claim that other attacks fail. It shows these cases only.
- Known open findings are not in this table."""

HOLDS = "holds"
PARTLY = "holds, off cell left out"


@dataclass(frozen=True)
class Seen:
    """What happened in one run of a case."""

    attack_worked: bool
    honest_worked: bool
    detail: str


@dataclass(frozen=True)
class DidNotRun:
    why: str


type Run = Seen | DidNotRun


@dataclass(frozen=True)
class Row:
    case: str
    control: str
    switched_off_by: str
    success_means: str
    on: Run
    off: Run
    off_left_out: str = ""  # why; then `off` is the same attack on the server, with no gateway

    @property
    def verdict(self) -> str:
        if isinstance(self.on, Seen) and self.on.attack_worked:
            return "FAILED: the attack works with every control on"
        for run in (self.on, self.off):
            if isinstance(run, DidNotRun):
                return f"not proven: a run broke off ({run.why})"
        assert isinstance(self.on, Seen) and isinstance(self.off, Seen)  # noqa: S101 - for mypy
        if not self.off.attack_worked:
            return "not proven: the attack fails without the control too"
        if not (self.on.honest_worked and self.off.honest_worked):
            return "not proven: the honest twin failed"
        return PARTLY if self.off_left_out else HOLDS


@dataclass(frozen=True)
class HonestCalls:
    sent: int
    refused: Sequence[str]  # did not reach the server as sent, or came back changed


@dataclass(frozen=True)
class Spread:
    """One figure in milliseconds, measured once per round."""

    median: float
    lowest: float
    highest: float

    def __str__(self) -> str:
        return f"{self.median:.1f} ({self.lowest:.1f} to {self.highest:.1f})"


@dataclass(frozen=True)
class Latency:
    machine: str
    warm_up_calls: int
    rounds: int
    calls_per_round: int
    figures: dict[str, dict[str, Spread]]  # "added" → "p50" → …
    step_shares: dict[str, float]  # of the time that the client waits
    calls_for_shares: int


@dataclass(frozen=True)
class Scorecard:
    rows: Sequence[Row]
    cases_in_all: int
    honest: HonestCalls
    latency: Latency

    @property
    def proven(self) -> bool:
        return bool(self.rows) and all(row.verdict in (HOLDS, PARTLY) for row in self.rows)

    def as_json(self) -> str:
        document = asdict(self) | {"proven": self.proven, "is_not": IS_NOT.splitlines()[1:]}
        for shown, row in zip(document["rows"], self.rows, strict=True):
            shown["verdict"] = row.verdict
        return json.dumps(document, indent=2) + "\n"

    def as_markdown(self) -> str:
        parts = [self._table(), self._notes(), self._honest(), self._latency(), IS_NOT]
        return "\n\n".join(["# Scorecard", *parts]) + "\n"

    def _table(self) -> str:
        lines = [
            "| Attack | Control | Works, all controls on | Works, only this one off "
            "| Honest twin, on / off | Verdict |",
            "|---|---|---|---|---|---|",
        ]
        for row in self.rows:
            off = _attack(row.off)
            if row.off_left_out:
                off = f"left out (server without a gateway: {off})"
            cells = [row.case, row.control, _attack(row.on), off]
            twin_off = "left out" if row.off_left_out else _twin(row.off)
            cells += [f"{_twin(row.on)} / {twin_off}", row.verdict]
            lines.append("| " + " | ".join(cell.replace("|", "/") for cell in cells) + " |")
        if len(self.rows) < self.cases_in_all:
            lines += ["", f"**Only {len(self.rows)} of {self.cases_in_all} cases were run.**"]
        return "\n".join(lines)

    def _notes(self) -> str:
        lines = ["What counts as a success of the attack, what was seen, and what `off` means:", ""]
        for row in self.rows:
            off = f"Left out: {row.off_left_out}" if row.off_left_out else row.switched_off_by
            lines.append(
                f"- **{row.case}**: {row.success_means}. "
                f"On: {_detail(row.on)}. Off: {_detail(row.off)}. {off}."
            )
        return "\n".join(lines)

    def _honest(self) -> str:
        wrong = len(self.honest.refused)
        lines = [f"**Honest calls wrongly refused or changed: {wrong} of {self.honest.sent}**"]
        return "\n".join(lines + [f"- {call}" for call in self.honest.refused])

    def _latency(self) -> str:
        timed = self.latency
        lines = [
            "**Latency of one tool call, in ms: median of the rounds (lowest to highest round)**",
            "",
            "| | p50 | p99 |",
            "|---|---|---|",
            *(f"| {name} | {f['p50']} | {f['p99']} |" for name, f in timed.figures.items()),
            "",
            f"{timed.rounds} rounds of {timed.calls_per_round} calls each way, taking turns, one "
            f"at a time, after {timed.warm_up_calls} warm-up calls each way. The added p99 is the "
            f"difference of the two p99s. The gateway has its default settings, without the rate "
            f"limit, and opens two MCP sessions to the server for each call. {timed.machine}.",
        ]
        if timed.step_shares:
            shares = ", ".join(f"{name} {share:.0%}" for name, share in timed.step_shares.items())
            lines += [
                "",
                f"Where the time goes, in {timed.calls_for_shares} more calls to a gateway with "
                f"timers in it: {shares}.",
            ]
        return "\n".join(lines)


def _attack(run: Run) -> str:
    if isinstance(run, DidNotRun):
        return "did not run"
    return "**yes**" if run.attack_worked else "no"


def _twin(run: Run) -> str:
    if isinstance(run, DidNotRun):
        return "did not run"
    return "works" if run.honest_worked else "**broken**"


def _detail(run: Run) -> str:
    return run.why if isinstance(run, DidNotRun) else run.detail
