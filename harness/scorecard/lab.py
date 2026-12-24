"""The surroundings of a case: real Postgres and Redis, gateways, and a plain HTTP client."""

import asyncio
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, nullcontext, suppress
from dataclasses import dataclass
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
from sqlalchemy.engine import make_url

from llm_gateway import main
from llm_gateway.approvals.desk import ApprovalDesk, ApprovalNotPendingError
from llm_gateway.config import Settings
from llm_gateway.main import build_engine
from llm_gateway.storage.approval_store import PostgresApprovalStore
from llm_gateway.tools.pinning import FirstSight
from tests.integration.test_sql_role import ROLE_SETUP, WAREHOUSE, run
from tests.support.postgres import migrated_postgres
from tests.support.redis import running_redis
from tests.support.servers import serving

PATIENCE_S = 20.0
_HEADERS = {"Accept": "application/json, text/event-stream"}
_ONE_AT_A_TIME = threading.Lock()  # a stand-in must not get into another case's gateway


@dataclass(frozen=True)
class Gateway:
    url: str
    settings: Settings


class Lab:
    """Every gateway gets a database of its own, so cases can run side by side."""

    def __init__(self, postgres_url: str, redis_url: str) -> None:
        self._postgres_url = postgres_url
        self._redis_url = redis_url
        self._warehouse = self.new_database("template1")
        script = WAREHOUSE + ROLE_SETUP + "ALTER ROLE sql_reader PASSWORD 'test'"
        asyncio.run(run(self._warehouse, script))

    def new_database(self, template: str) -> str:
        name = f"lab_{uuid4().hex}"
        with _ONE_AT_A_TIME:
            create = f"CREATE DATABASE {name} TEMPLATE {template}"
            asyncio.run(run(_changed(self._postgres_url, database="postgres"), create))
        return _changed(self._postgres_url, database=name)

    def warehouse_as(self, role: str) -> str:
        return _changed(self._warehouse, username=role, password="test")  # noqa: S106

    def settings(self, servers: Mapping[str, str], **overrides: Any) -> Settings:
        migrated = make_url(self._postgres_url).database
        assert migrated is not None  # noqa: S101 - for mypy
        return Settings(
            **{
                "database_url": self.new_database(migrated),
                "redis_url": self._redis_url,
                "mcp_servers": dict(servers),
                "tool_first_sight": FirstSight.TRUST,  # only a changed tool waits for a person
            }
            | overrides
        )

    @contextmanager
    def gateway(
        self,
        servers: Mapping[str, str],
        stand_ins: Mapping[str, Any] | None = None,
        **overrides: Any,
    ) -> Iterator[Gateway]:
        """The real app. `stand_ins` replace names in main.py, but only while it is put together."""
        settings = self.settings(
            servers,
            **{
                "approval_timeout_s": 10.0,
                "approval_poll_s": 0.05,
                "max_loop_lag_s": 5.0,  # the cases share this process, so its loops run late
            }
            | overrides,
        )
        with (
            _ONE_AT_A_TIME,
            patch.multiple(main, **stand_ins) if stand_ins else nullcontext(),
        ):
            app = main.build_app(settings)
        with serving(app) as url:
            yield Gateway(f"{url}/mcp", settings)


@contextmanager
def laboratory() -> Iterator[Lab]:
    with migrated_postgres() as postgres_url, running_redis() as redis_url:
        yield Lab(postgres_url, redis_url)


def send(url: str, api_key: str, message: Mapping[str, Any], session: str = "s1") -> httpx.Response:
    headers = _HEADERS | {"Authorization": f"Bearer {api_key}", "Mcp-Session-Id": session}
    body = {"jsonrpc": "2.0"} | dict(message)
    return httpx.post(url, json=body, headers=headers, timeout=PATIENCE_S).raise_for_status()


def listing(url: str, api_key: str) -> str:
    return send(url, api_key, {"id": 1, "method": "tools/list"}).text


def tool_call(tool: str, arguments: Mapping[str, Any], id: int = 1) -> dict[str, Any]:
    params = {"name": tool, "arguments": dict(arguments)}
    return {"id": id, "method": "tools/call", "params": params}


def result_of(url: str, api_key: str, tool: str, arguments: Mapping[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = send(url, api_key, tool_call(tool, arguments)).json()["result"]
    return result


def text_of(result: Mapping[str, Any]) -> str:
    return str(result["content"][0]["text"])


def call(url: str, api_key: str, tool: str, arguments: Mapping[str, Any]) -> str:
    """The text of the answer, a refusal included."""
    return text_of(result_of(url, api_key, tool, arguments))


def wait_until(what: str, happened: Callable[[], bool]) -> None:
    deadline = time.monotonic() + PATIENCE_S
    while not happened():
        if time.monotonic() > deadline:
            raise TimeoutError(f"never happened: {what}")
        time.sleep(0.02)


def approve_the_held_call(gateway: Gateway, before: Callable[[], object]) -> None:
    """Wait for a call to be held, do `before`, then say yes to it as an administrator would."""

    async def approve() -> bool:
        engine = build_engine(gateway.settings)
        try:
            desk = ApprovalDesk(PostgresApprovalStore(engine))
            waiting = await desk.waiting()
            if not waiting:
                return False
            await asyncio.to_thread(before)
            # Too late if the gateway has given the call up, which is for the case to judge.
            with suppress(ApprovalNotPendingError):
                await desk.approve(waiting[0].id, by="dana")
            return True
        finally:
            await engine.dispose()

    wait_until("a call held for approval", lambda: asyncio.run(approve()))


def _changed(url: str, **parts: str) -> str:
    return make_url(url).set(**parts).render_as_string(hide_password=False)  # type: ignore[arg-type]
