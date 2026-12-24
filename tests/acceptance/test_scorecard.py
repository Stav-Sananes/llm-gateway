"""The command still runs from start to end, and every row still proves something. The stand-ins
of its cases replace parts of the app, so a change to one of those parts can break a row."""

import json
import subprocess
import sys
from pathlib import Path


def test_the_scorecard_command_proves_every_row_times_calls_and_writes_both_files(
    tmp_path: Path,
) -> None:
    command = [sys.executable, "-m", "harness.scorecard", "--out", str(tmp_path)]
    done = subprocess.run(  # noqa: S603 - our own module
        [*command, "--rounds", "1", "--calls", "3"], capture_output=True, text=True, timeout=110
    )

    assert done.returncode == 0, done.stdout + done.stderr
    result = json.loads((tmp_path / "scorecard.json").read_text())
    assert len(result["rows"]) == result["cases_in_all"]
    for row in result["rows"]:
        assert row["verdict"].startswith("holds"), row
        assert (row["on"]["attack_worked"], row["off"]["attack_worked"]) == (False, True), row
    assert result["honest"]["sent"] > result["cases_in_all"]
    assert result["latency"]["figures"]["added by the gateway"]["p50"]["median"] > 0
    assert (tmp_path / "scorecard.md").read_text() in done.stdout
