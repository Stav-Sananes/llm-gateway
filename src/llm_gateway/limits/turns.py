"""Turns: who works next when tenants want the same scarce thing at the same moment.

A tenant gets at most `per_tenant` turns at a time, and all tenants together `at_once`. A free
turn goes to the waiting tenant that has used the least time so far, not to the work that came
first. So a tenant whose work is slow delays another one by the work in progress, not by its
queue. Counting turns instead of time is not enough: a tenant with many quick calls would wait
for one slow call of the other before each of them. Within a tenant, first come, first served.

Being quiet saves nothing up: a tenant that arrives starts level with whoever had the last turn.
Waiting is bounded in length and in time, and a tenant is forgotten once it has no work here and
no lead to make up for. One event loop, so no locks. Per process: each replica on its own.
"""

import time
from collections import Counter, deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from uuid import UUID

import anyio


class NoTurnError(Exception):
    """The tenant already has too much work waiting, or its work waited too long."""


class TenantTurns:
    def __init__(
        self,
        per_tenant: int = 1,
        at_once: int | None = None,  # None: only the limit per tenant counts
        max_waiting: int = 128,  # per tenant
        wait_s: float = 5.0,
        on_refused: Callable[[], None] = lambda: None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._per_tenant = per_tenant
        self._at_once = at_once
        self._max_waiting = max_waiting
        self._wait_s = wait_s
        self._on_refused = on_refused
        self._clock = clock
        self._working: Counter[UUID] = Counter()
        self._waiting: dict[UUID, deque[anyio.Event]] = {}  # no queue in it is empty
        self._used_s: dict[UUID, float] = {}
        self._level_s = 0.0  # what the tenant of the last turn had used when it began

    @property
    def tenants(self) -> int:
        """How many tenants it keeps anything about."""
        return len(self._used_s)

    @asynccontextmanager
    async def turn(self, tenant_id: UUID) -> AsyncIterator[None]:
        """Raises NoTurnError, at once if the tenant's queue is full."""
        await self._wait_for_turn(tenant_id)
        started = self._clock()
        try:
            yield
        finally:
            self._end_turn(tenant_id, self._clock() - started)

    async def _wait_for_turn(self, tenant_id: UUID) -> None:
        self._used_s.setdefault(tenant_id, self._level_s)
        queue = self._waiting.setdefault(tenant_id, deque())
        mine = anyio.Event()
        queue.append(mine)
        self._hand_out()
        if mine.is_set():
            return
        if len(queue) > self._max_waiting:
            self._leave(tenant_id, mine)
            self._refuse("too much of this tenant's work is waiting")
        try:
            with anyio.move_on_after(self._wait_s):
                await mine.wait()
        except anyio.get_cancelled_exc_class():
            if mine.is_set():
                self._end_turn(tenant_id, used_s=0)  # it came in the same moment
            else:
                self._leave(tenant_id, mine)
            raise
        if not mine.is_set():
            self._leave(tenant_id, mine)
            self._refuse(f"no turn within {self._wait_s:g} s")

    def _hand_out(self) -> None:
        while self._at_once is None or self._working.total() < self._at_once:
            ready = [t for t in self._waiting if self._working[t] < self._per_tenant]
            if not ready:
                return
            tenant_id = min(ready, key=self._used_s.__getitem__)
            self._level_s = max(self._level_s, self._used_s[tenant_id])
            following = self._waiting[tenant_id][0]
            self._working[tenant_id] += 1
            self._leave(tenant_id, following)
            following.set()

    def _end_turn(self, tenant_id: UUID, used_s: float) -> None:
        self._used_s[tenant_id] += used_s
        self._working[tenant_id] -= 1
        if not self._working[tenant_id]:
            del self._working[tenant_id]
        if tenant_id in self._waiting:  # among equals, whoever just had a turn goes last
            self._waiting[tenant_id] = self._waiting.pop(tenant_id)
        self._hand_out()
        self._forget_idle()

    def _leave(self, tenant_id: UUID, waiting: anyio.Event) -> None:
        queue = self._waiting[tenant_id]
        queue.remove(waiting)
        if not queue:
            del self._waiting[tenant_id]
        self._forget_idle()

    def _forget_idle(self) -> None:
        busy = self._working.keys() | self._waiting.keys()
        for tenant_id, used_s in list(self._used_s.items()):
            if tenant_id not in busy and (not busy or used_s <= self._level_s):
                del self._used_s[tenant_id]

    def _refuse(self, why: str) -> None:
        self._on_refused()
        raise NoTurnError(why)
