"""Shares: running tool calls and listings have a fixed number of places, for all tenants.

A tenant may take a place while it holds fewer than are still free. So a tenant alone gets half
of them, and the next one half of the rest. A tenant that holds more than that, because it was
there first, gets no new place until enough of its calls end, so busy tenants drift to equal
shares. There is no number to tune. The rule can't make places: of 256, eight tenants that all
take everything they can leave one, and a ninth takes that.

A call that waits for a person takes no running place. It costs almost nothing, but it can last
50 seconds, and a few tenants whose approver is at lunch would stop everyone's ordinary calls.
Waiting calls have as many places of their own, shared out by the same rule. Once approved, a
call gets a running place back even if that is one too many: refusing it then would throw a
person's decision away.

Per process, like all admission.
"""

import random
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from uuid import UUID

from llm_gateway.approvals.ports import TooManyPendingError
from llm_gateway.http.admission import Admission, AtCapacityError


class OverShareError(AtCapacityError):
    """This tenant uses its share. Others still get in."""


class _Places:
    def __init__(self, total: int) -> None:
        self._total = total
        self._held: Counter[UUID] = Counter()  # only tenants that hold a place

    @property
    def tenants(self) -> set[UUID]:
        return set(self._held)

    def free(self) -> int:
        return self._total - self._held.total()

    def has_room_for(self, tenant_id: UUID) -> bool:
        return self._held[tenant_id] < self.free()

    def take(self, tenant_id: UUID) -> None:
        self._held[tenant_id] += 1

    def give_back(self, tenant_id: UUID) -> None:
        self._held[tenant_id] -= 1
        if not self._held[tenant_id]:
            del self._held[tenant_id]


class TenantShares:
    def __init__(
        self,
        door: Admission,  # refuses everyone while the event loop runs late
        total: int = 256,
        on_refused: Callable[[str], None] = lambda kind: None,
    ) -> None:
        self._door = door
        self._running, self._parked = _Places(total), _Places(total)
        self._on_refused = on_refused

    @property
    def tenants(self) -> int:
        """How many tenants it keeps anything about."""
        return len(self._running.tenants | self._parked.tenants)

    def admit(self, tenant_id: UUID) -> "Place":
        """A place to release when the work is done. Raises AtCapacityError, or OverShareError
        when only this tenant is refused."""
        self._door.refuse_if_lagging()
        if not self._running.has_room_for(tenant_id):
            full = self._running.free() <= 0
            self._on_refused("tool_call" if full else "tenant_share")
            # Jittered, so refused clients don't all come back in the same second.
            raise (AtCapacityError if full else OverShareError)(random.randint(1, 3))  # noqa: S311
        self._running.take(tenant_id)
        return Place(self, tenant_id)

    def _release(self, tenant_id: UUID) -> None:
        self._running.give_back(tenant_id)

    @contextmanager
    def _parking(self, tenant_id: UUID) -> Iterator[None]:
        if not self._parked.has_room_for(tenant_id):
            self._on_refused("held_call")
            raise TooManyPendingError("too many calls wait for approval at this replica")
        self._parked.take(tenant_id)
        self._running.give_back(tenant_id)
        try:
            yield
        finally:
            self._parked.give_back(tenant_id)
            self._running.take(tenant_id)


class Place:
    def __init__(self, shares: TenantShares, tenant_id: UUID) -> None:
        self._shares = shares
        self._tenant_id = tenant_id
        self._released = False

    def release(self) -> None:
        """Idempotent: the first call frees the place."""
        if not self._released:
            self._released = True
            self._shares._release(self._tenant_id)

    def parked(self) -> AbstractContextManager[None]:
        """While the call waits for a person. Raises TooManyPendingError."""
        return self._shares._parking(self._tenant_id)
