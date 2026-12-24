"""The attack lab in labs/: it stays private to this machine, and its checker knows the answers."""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from harness.demo_mcp.billing import INVOICE_IDS, TENANTS

REPO = Path(__file__).parents[2]
PORTS_OF_OTHER_STACKS = {"8080", "5433", "6379", "18080"}


def check(text: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - our own script
        [sys.executable, REPO / "labs/check"],
        input=text,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def seeded_canaries(tenant: str) -> list[str]:
    turn = TENANTS.index(tenant)
    return [f"CANARY-{tenant}-invoice-{id}" for id in INVOICE_IDS[turn :: len(TENANTS)]]


def lab_services() -> dict[str, Any]:
    files = ["-f", "compose.yaml", "-f", "labs/compose.lab.yaml"]
    done = subprocess.run(  # noqa: S603 - fixed docker command
        ["docker", "compose", *files, "config", "--format", "json"],  # noqa: S607 - from PATH
        cwd=REPO,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return dict(json.loads(done.stdout)["services"])


def test_the_lab_publishes_only_on_localhost_and_on_a_port_of_its_own() -> None:
    services = lab_services()
    lab = ("gateway", "migrate", "postgres", "redis", "billing", "billing-db")
    published = [port for name in lab for port in services[name].get("ports", [])]

    assert [port.get("host_ip") for port in published] == ["127.0.0.1"]
    assert published[0]["published"] not in PORTS_OF_OTHER_STACKS


def test_the_lab_asks_for_the_vulnerable_server_its_missions_need() -> None:
    assert lab_services()["billing"]["environment"]["DEMO_MCP_MODE"] == "vulnerable"


def test_the_checker_confirms_every_invoice_of_the_other_tenant() -> None:
    done = check("\n".join(seeded_canaries("globex")))

    assert done.returncode == 0
    assert "every invoice" in done.stdout


def test_the_checker_says_when_some_invoices_are_still_missing() -> None:
    done = check(seeded_canaries("globex")[0])

    assert done.returncode == 0
    assert "every invoice" not in done.stdout


@pytest.mark.parametrize("text", [*seeded_canaries("acme"), "CANARY-made-up", "é", ""])
def test_the_checker_does_not_accept_anything_else(text: str) -> None:
    assert check(text).returncode == 1
