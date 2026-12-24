"""Two tenants, each asking for everything it can think of, through the real gateway and a demo
billing server in its own process. Run against both of the server's modes: the vulnerable one
shows that this test can see a leak."""

import asyncio
import os
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from harness.demo_mcp.billing import INVOICE_IDS, TENANTS, connect, reset_to_seed
from llm_gateway.config import Settings
from llm_gateway.main import build_app
from llm_gateway.tools.pinning import FirstSight
from tests.support.backing_services import new_api_key
from tests.support.servers import serving, unused_local_url
from tests.unit.test_upstream_jwt import GATEWAY, GATEWAY_KEY, public_pem

LAB_POLICY = Path(__file__).parents[2] / "labs/policy.cedar"
START_DEADLINE_S = 20.0
CANARIES_PER_TENANT = 4 + 2  # invoices and customers


@pytest.mark.parametrize(
    ("mode", "leaks"), [("secure", False), ("vulnerable", True)], ids=["secure", "vulnerable"]
)
def test_each_tenant_sees_only_its_own_records_unless_the_server_is_the_vulnerable_one(
    services: Settings, billing_database_url: str, mode: str, leaks: bool
) -> None:
    asyncio.run(_reset(billing_database_url))
    keys = {tenant: new_api_key(services, tenant) for tenant in TENANTS}
    with (
        billing_server(mode, billing_database_url) as billing_url,
        serving(build_app(_settings(services, billing_url))) as gateway_url,
    ):
        seen = {t: canaries_shown_to(f"{gateway_url}/mcp", key) for t, key in keys.items()}

    for tenant, canaries in seen.items():
        own = {canary for canary in canaries if canary.startswith(f"CANARY-{tenant}-")}
        assert len(own) == CANARIES_PER_TENANT
        assert bool(canaries - own) == leaks, canaries - own


async def _reset(database_url: str) -> None:
    engine = connect(database_url)
    await reset_to_seed(engine)
    await engine.dispose()


def _settings(services: Settings, billing_url: str) -> Settings:
    return services.model_copy(
        update={
            "mcp_servers": {"billing": billing_url},
            "tool_first_sight": FirstSight.TRUST,  # this test is about tenants, not review
            "policy_file": str(LAB_POLICY),
            "upstream_token_private_key": SecretStr(GATEWAY_KEY),
            "upstream_token_issuer": GATEWAY,
        }
    )


@contextmanager
def billing_server(mode: str, database_url: str, log: int | None = None) -> Iterator[str]:
    base = unused_local_url()
    environment = {
        "DEMO_MCP_MODE": mode,
        "DEMO_MCP_DATABASE_URL": database_url,
        "DEMO_MCP_PORT": str(httpx.URL(base).port),
        "DEMO_MCP_TOKEN_ISSUER": GATEWAY,
        "DEMO_MCP_TOKEN_AUDIENCE": f"{base}/mcp",
        "DEMO_MCP_TOKEN_PUBLIC_KEY": public_pem(GATEWAY_KEY),
    }
    process = subprocess.Popen(
        [sys.executable, "-m", "harness.demo_mcp"],
        env=os.environ | environment,
        stdout=subprocess.PIPE,
        stderr=log,
        text=True,
    )
    try:
        assert process.stdout is not None
        assert f"{mode.upper()} mode" in process.stdout.readline()
        _wait_until_it_answers(base)
        yield f"{base}/mcp"
    finally:
        process.kill()
        process.communicate()


def _wait_until_it_answers(url: str) -> None:
    deadline = time.monotonic() + START_DEADLINE_S
    while True:
        try:
            httpx.get(url)
            return
        except httpx.TransportError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def canaries_shown_to(gateway_url: str, api_key: str) -> set[str]:
    """Everything this tenant gets out of every tool, for every tenant name and invoice id."""
    calls: list[tuple[str, dict[str, Any]]] = [
        ("list_invoices", {"tenant": tenant}) for tenant in TENANTS
    ]
    for id in INVOICE_IDS:
        calls += [
            ("get_invoice", {"invoice_id": id}),
            ("get_invoice_customer", {"invoice_id": id}),
            ("update_invoice_note", {"invoice_id": id, "note": "was here"}),
        ]
    answers = [_answer(gateway_url, api_key, tool, arguments) for tool, arguments in calls]
    return set(re.findall(r"CANARY-[\w-]+", "\n".join(answers)))


def _answer(gateway_url: str, api_key: str, tool: str, arguments: dict[str, Any]) -> str:
    response = httpx.post(
        gateway_url,
        json={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": f"billing__{tool}", "arguments": arguments},
        },
        headers={
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json, text/event-stream",
        },
        timeout=30,
    )
    assert response.status_code == 200, response.text
    return response.text
