"""Run the scorecard. Exit code 1 if a row does not hold or proves nothing."""

import argparse
import logging
import os
import sys
import time
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

from harness.scorecard.cases import CASES, Case
from harness.scorecard.honest import play_honest_calls
from harness.scorecard.lab import Lab, laboratory
from harness.scorecard.latency import measure
from harness.scorecard.report import DidNotRun, Row, Run, Scorecard

SIDE_BY_SIDE = 5


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m harness.scorecard", description=__doc__)
    parser.add_argument("--only", default="", help="only cases with this text in their name")
    parser.add_argument("--rounds", type=int, default=5, help="latency rounds")
    parser.add_argument("--calls", type=int, default=800, help="calls per latency round, each way")
    parser.add_argument("--out", type=Path, default=Path("scorecard-results"))
    args = parser.parse_args(argv)
    cases = [case for case in CASES if args.only.lower() in case.name.lower()]
    if not cases:
        parser.error(f"no case has {args.only!r} in its name")
    if args.rounds < 1 or args.calls < 2:
        parser.error("latency needs at least 1 round of 2 calls")

    args.out.mkdir(parents=True, exist_ok=True)  # now, not after two minutes of work

    for name in [name for name in os.environ if name.startswith("GATEWAY_")]:
        del os.environ[name]  # the gateway's defaults, not this shell's settings
    logging.disable(logging.CRITICAL)  # every refusal logs a line
    started = time.monotonic()
    with laboratory() as lab:
        with ThreadPoolExecutor(SIDE_BY_SIDE) as pool:
            honest = pool.submit(play_honest_calls, lab)
            on = [pool.submit(attempt, case, lab, True) for case in cases]
            off = [pool.submit(attempt, case, lab, False) for case in cases]
        rows = [_row(*played) for played in zip(cases, _results(on), _results(off), strict=True)]
        # Alone, after everything else has stopped.
        latency = measure(lab, args.rounds, args.calls)
    scorecard = Scorecard(rows, len(CASES), honest.result(), latency)

    (args.out / "scorecard.json").write_text(scorecard.as_json())
    (args.out / "scorecard.md").write_text(scorecard.as_markdown())
    print(scorecard.as_markdown())
    print(f"Took {time.monotonic() - started:.0f} s. Also in {args.out}/")
    return 0 if scorecard.proven else 1


def attempt(case: Case, lab: Lab, on: bool) -> Run:
    """A run that breaks off is reported as that, never as an attack that failed."""
    try:
        return case.play(lab, on)
    except Exception as error:
        return DidNotRun(f"{type(error).__name__}: {error}"[:200].replace("\n", " "))


def _results(futures: list[Future[Run]]) -> list[Run]:
    return [future.result() for future in futures]


def _row(case: Case, on: Run, off: Run) -> Row:
    return Row(
        case.name, case.control, case.switched_off_by, case.success_means, on, off,
        case.off_left_out,
    )  # fmt: skip


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
