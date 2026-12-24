"""What a tool call costs through the gateway, against the same call straight to the server.

The gateway and the server are processes of their own, as in real life. The two ways take turns
call by call, so a slow moment of the machine hits both.
"""

import json
import os
import platform
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from statistics import median, quantiles
from typing import Any
from unittest.mock import patch

import httpx
from starlette.applications import Starlette

from harness.fake_mcp import McpCallLog, create_fake_sql_server
from harness.scorecard.lab import PATIENCE_S, Lab, wait_until
from harness.scorecard.report import Latency, Spread
from llm_gateway.audit.log import AuditLog
from llm_gateway.config import Settings
from llm_gateway.providers.mcp_upstreams import HttpMcpUpstreams
from llm_gateway.tools.definition_check import DefinitionCheck
from tests.support.backing_services import new_api_key
from tests.support.servers import unused_local_url
from tests.unit.test_upstream_jwt import GATEWAY_KEY

SQL = {"sql": "SELECT * FROM analytics.orders"}
NO_RATE_LIMIT: dict[str, Any] = {
    "mcp_rate_limit_burst": 1_000_000,
    "mcp_rate_limit_per_s": 1_000_000.0,
}
WARM_UP_CALLS = 50
_STEPS: dict[str, tuple[type, str]] = {
    "definition check (asks the server)": (DefinitionCheck, "check"),
    "the call itself": (HttpMcpUpstreams, "call"),
    "audit writes": (AuditLog, "record"),
}


def sql_server() -> Starlette:
    return create_fake_sql_server(McpCallLog())


def measure(lab: Lab, rounds: int, calls: int) -> Latency:
    serve_sql = [sys.executable, "-m", "uvicorn", "--factory", f"{__name__}:sql_server"]
    with _process(lambda port: [*serve_sql, "--port", port], {}) as base:
        server = f"{base}/mcp"
        settings = lab.settings(
            {"sql": server}, upstream_token_private_key=GATEWAY_KEY, **NO_RATE_LIMIT
        )
        key = new_api_key(settings)
        serve = [str(Path(sys.executable).with_name("llm-gateway")), "serve"]
        with _process(lambda _: serve, _environment(settings)) as gateway:
            ways = _ways(server, f"{gateway}/mcp", key)
            for _ in range(WARM_UP_CALLS):
                _round(ways, 1)
            timed = [_round(ways, calls) for _ in range(rounds)]
        shares = _step_shares(lab, server, calls)
    return Latency(
        _machine(), WARM_UP_CALLS, rounds, calls, _figures(timed), shares, calls_for_shares=calls
    )


def _figures(timed: list[dict[str, list[float]]]) -> dict[str, dict[str, Spread]]:
    figures: dict[str, dict[str, Spread]] = {}
    for figure, percent in (("p50", 50), ("p99", 99)):
        direct = [_percentile(one["direct"], percent) for one in timed]
        gateway = [_percentile(one["gateway"], percent) for one in timed]
        added = [slow - fast for slow, fast in zip(gateway, direct, strict=True)]
        for name, values in (
            ("straight to the server", direct),
            ("through the gateway", gateway),
            ("added by the gateway", added),
        ):
            spread = Spread(median(values), min(values), max(values))
            figures.setdefault(name, {})[figure] = spread
    return figures


def _ways(server: str, gateway: str, key: str) -> dict[str, Callable[[], None]]:
    def way(url: str, tool: str) -> Callable[[], None]:
        client = httpx.Client(timeout=PATIENCE_S)
        headers = {
            "Authorization": f"Bearer {key}",
            "Accept": "application/json, text/event-stream",
        }
        params = {"name": tool, "arguments": SQL}
        message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}

        def one_call() -> None:
            answer = client.post(url, json=message, headers=headers)
            if "42" not in answer.text:  # a refusal is quick, and must not be timed as a call
                raise RuntimeError(f"a timed call failed: {answer.text[:200]}")

        return one_call

    return {"direct": way(server, "query"), "gateway": way(gateway, "sql__query")}


def _round(ways: dict[str, Callable[[], None]], calls: int) -> dict[str, list[float]]:
    times: dict[str, list[float]] = {way: [] for way in ways}
    for _ in range(calls):
        for way, one_call in ways.items():
            started = time.perf_counter()
            one_call()
            times[way].append((time.perf_counter() - started) * 1000)
    return times


def _percentile(times: list[float], percent: int) -> float:
    return quantiles(times, n=100, method="inclusive")[percent - 1]


def _step_shares(lab: Lab, server: str, calls: int) -> dict[str, float]:
    """From a gateway in this process with timers around its steps, so it gives shares only."""
    spent: defaultdict[str, float] = defaultdict(float)

    def timed(name: str, step: Callable[..., Any]) -> Callable[..., Any]:
        async def timed_step(*args: Any, **kwargs: Any) -> Any:
            started = time.perf_counter()
            try:
                return await step(*args, **kwargs)
            finally:
                spent[name] += time.perf_counter() - started

        return timed_step

    with ExitStack() as timers:
        for name, (owner, method) in _STEPS.items():
            timers.enter_context(patch.object(owner, method, timed(name, getattr(owner, method))))
        with lab.gateway(
            {"sql": server}, upstream_token_private_key=GATEWAY_KEY, **NO_RATE_LIMIT
        ) as gateway:
            key = new_api_key(gateway.settings)
            only_gateway = {"gateway": _ways(server, gateway.url, key)["gateway"]}
            _round(only_gateway, WARM_UP_CALLS)
            spent.clear()
            whole_s = sum(_round(only_gateway, calls)["gateway"]) / 1000
    shares = {name: seconds / whole_s for name, seconds in spent.items()}
    return shares | {"everything else": 1 - sum(shares.values())}


@contextmanager
def _process(command_for: Callable[[str], list[str]], environment: dict[str, str]) -> Iterator[str]:
    """Runs until the end of the context. Yields its URL once it answers."""
    url = unused_local_url()
    port = str(httpx.URL(url).port)
    command = command_for(port)
    process = subprocess.Popen(  # noqa: S603 - our own modules
        command,
        env=os.environ | environment | {"GATEWAY_PORT": port},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def answers() -> bool:
        if process.poll() is not None:
            raise RuntimeError(f"{command[0]} stopped with exit code {process.returncode}")
        try:
            httpx.get(url)
        except httpx.TransportError:
            return False
        return True

    try:
        wait_until(f"{command[0]} answers", answers)
        yield url
    finally:
        process.kill()
        process.wait()


def _environment(settings: Settings) -> dict[str, str]:
    key = settings.upstream_token_private_key
    assert key is not None  # noqa: S101 - for mypy
    return {
        "GATEWAY_HOST": "127.0.0.1",
        "GATEWAY_DATABASE_URL": settings.database_url,
        "GATEWAY_REDIS_URL": settings.redis_url,
        "GATEWAY_MCP_SERVERS": json.dumps(settings.mcp_servers),
        "GATEWAY_TOOL_FIRST_SIGHT": settings.tool_first_sight.value,
        "GATEWAY_UPSTREAM_TOKEN_PRIVATE_KEY": key.get_secret_value(),
        "GATEWAY_MCP_RATE_LIMIT_BURST": str(settings.mcp_rate_limit_burst),
        "GATEWAY_MCP_RATE_LIMIT_PER_S": str(settings.mcp_rate_limit_per_s),
    }


def _machine() -> str:
    chip = platform.processor()
    if sys.platform == "darwin":
        ask = ["/usr/sbin/sysctl", "-n", "machdep.cpu.brand_string"]
        chip = subprocess.run(ask, capture_output=True, text=True, check=False).stdout.strip()  # noqa: S603
    load = os.getloadavg()[0]
    return (
        f"{chip}, {os.cpu_count()} cores, {platform.platform()}, Python "
        f"{platform.python_version()}, load average {load:.1f} at the end, Postgres and Redis in "
        "Docker on the same machine"
    )
