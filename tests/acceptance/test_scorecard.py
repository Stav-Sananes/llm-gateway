"""The command still runs from start to end. One case and a few timed calls: the rest of its
cases have acceptance tests of their own."""

import json
import subprocess
import sys
from pathlib import Path


def test_the_scorecard_command_plays_a_case_times_calls_and_writes_both_files(
    tmp_path: Path,
) -> None:
    case = "Argument the tool does not declare"
    command = [sys.executable, "-m", "harness.scorecard", "--only", case, "--out", str(tmp_path)]
    done = subprocess.run(  # noqa: S603 - our own module
        [*command, "--rounds", "1", "--calls", "3"], capture_output=True, text=True, timeout=110
    )

    assert done.returncode == 0, done.stdout + done.stderr
    result = json.loads((tmp_path / "scorecard.json").read_text())
    [row] = result["rows"]
    assert row["case"] == case and row["verdict"] == "holds"
    assert (row["on"]["attack_worked"], row["off"]["attack_worked"]) == (False, True)
    assert result["honest"]["sent"] > result["cases_in_all"]
    assert result["latency"]["figures"]["added by the gateway"]["p50"]["median"] > 0
    assert (tmp_path / "scorecard.md").read_text() in done.stdout
