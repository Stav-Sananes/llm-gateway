"""The harness image: it holds the demo billing server and only the gateway code that needs."""

import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).parents[2]


def test_the_files_let_into_the_image_are_enough_to_load_the_demo_server(tmp_path: Path) -> None:
    allowed = (REPO / "harness/Dockerfile.dockerignore").read_text().splitlines()
    for pattern in (line[1:] for line in allowed if line.startswith("!")):
        files = list(REPO.glob(pattern))
        assert files, f"{pattern} matches nothing"
        for file in files:
            copy = tmp_path / file.relative_to(REPO)
            copy.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(file, copy)

    done = subprocess.run(
        [
            sys.executable,
            "-c",
            "import harness.demo_mcp.__main__, llm_gateway as g; print(g.__file__)",
        ],
        cwd=tmp_path,
        env={"PYTHONPATH": str(tmp_path / "src")},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert done.returncode == 0, done.stderr
    assert Path(done.stdout.strip()).is_relative_to(tmp_path)  # not this repo's installed copy
