"""Room in memory for the answers of MCP servers, shared by all tenants.

A few bytes of JSON can become a hundred times as much memory once unpacked, and that is only
known while an answer is being read. Small answers, nearly all of them, go straight through. An
answer that turns out large waits, half read, for one of a few turns (turns.py: one per tenant,
so no tenant can take them all). It keeps the turn until nothing of it is left in memory.

Nothing can wait in a circle. A request takes one turn at most, for its large answers one after
another, and whoever has the turn waits for nobody but its own server, and not for long.

Per process, like all admission.
"""

import gc
import math
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from contextvars import ContextVar
from uuid import UUID

import anyio

from llm_gateway.limits.turns import NoTurnError, TenantTurns

MIB = 1024 * 1024
# Unpacked, for all answers of one request. Up to here they go through without a turn.
SMALL_ANSWERS = MIB * 3 // 4
LARGE_AT_ONCE = 3
_WAIT_S = 15.0
_READ_WITHIN_S = 5.0  # with a turn in hand; then the answer is cut off
# In units of the largest answer. Unpacking takes about three times what stays, but only one
# answer is unpacked at any moment. Each of the others is there up to one and a half times.
_LARGEST_ANSWERS_IN_MEMORY = 3 + 1.5 * (LARGE_AT_ONCE - 1)


class NoRoomError(Exception):
    """The rest of the answer was not read. The message says why, and never quotes the server."""


def memory_needed(largest: int, calls_at_once: int) -> int:
    """For all answers together, if one can take `largest` bytes unpacked."""
    return calls_at_once * SMALL_ANSWERS + int(largest * _LARGEST_ANSWERS_IN_MEMORY)


def largest_answer(memory_bytes: int, calls_at_once: int) -> int:
    """How large one answer may get, unpacked, so that all together stay within the memory."""
    left = memory_bytes - memory_needed(0, calls_at_once)
    return int(left / _LARGEST_ANSWERS_IN_MEMORY)


class UnpackedSize:
    """What JSON takes in memory once unpacked, estimated from its bytes as they come in.

    On the high side for every shape measured (docs/design/13). Punctuation inside a text counts
    too, because telling it apart would mean parsing.
    """

    def __init__(self) -> None:
        self._bytes = self._structure = 0
        self._wide = False

    def add(self, json: bytes) -> None:
        self._bytes += len(json)
        self._structure += 300 * json.count(b"{") + 200 * json.count(b"[")
        self._structure += 60 * (json.count(b",") + json.count(b":"))
        # One such character makes Python store its whole text with up to four bytes for each.
        self._wide = self._wide or not json.isascii() or b"\\u" in json

    @property
    def total(self) -> int:
        # A text is there about four times: as it came, unpacked, and twice on its way out.
        return self._structure + self._bytes * (10 if self._wide else 4)


class AnswerRoom:
    def __init__(
        self,
        largest: int = largest_answer(512 * MIB, 256),
        on_refused: Callable[[], None] = lambda: None,
        wait_s: float = _WAIT_S,
        read_within_s: float = _READ_WITHIN_S,
    ) -> None:
        self.largest = largest
        self._read_within_s = read_within_s
        self._turns = TenantTurns(1, LARGE_AT_ONCE, wait_s=wait_s, on_refused=on_refused)
        self._current: ContextVar[Stay | None] = ContextVar("answer_room_stay", default=None)

    @property
    def tenants(self) -> int:
        """How many tenants have a large answer here, or wait with one."""
        return self._turns.tenants

    @asynccontextmanager
    async def stay(self, tenant_id: UUID) -> AsyncIterator["Stay"]:
        """Whatever is read inside is out of memory at the end. Inside another stay it is a
        stay of its own, for answers that are dropped before the outer one goes on."""
        stay = Stay(lambda: self._turns.turn(tenant_id), self._read_within_s)
        token = self._current.set(stay)
        try:
            yield stay
        finally:
            self._current.reset(token)
            await stay.end()

    @asynccontextmanager
    async def reading(self, tenant_id: UUID) -> AsyncIterator["Reading"]:
        """For one exchange with a server. What it reads stays as long as the current stay."""
        current = self._current.get()
        async with nullcontext(current) if current else self.stay(tenant_id) as stay:
            reading = Reading(stay, self.largest)
            try:
                yield reading
            finally:
                reading.end()


class Stay:
    def __init__(
        self, new_turn: Callable[[], AbstractAsyncContextManager[None]], read_within_s: float
    ) -> None:
        self.kept = 0  # by readings that are over
        self.one_at_a_time = anyio.Semaphore(1)  # a listing reads from all servers at once
        self.readings: set[Reading] = set()
        self.reads_until = math.inf  # while it has a turn, soon
        self._new_turn = new_turn
        self._read_within_s = read_within_s
        self._turn: AbstractAsyncContextManager[None] | None = None
        self._ended = False

    async def take_turn(self) -> None:
        """Raises NoTurnError."""
        if self._turn is None:
            turn = self._new_turn()
            await turn.__aenter__()
            self._turn = turn
            if self._ended:  # the server is shutting down, and nobody would give it back
                await self.give_back()
                raise NoTurnError("the request is over")
            # All of them: a server that says nothing would keep the turn as well.
            self._read_until(anyio.current_time() + self._read_within_s)

    async def give_back(self) -> None:
        turn, self._turn = self._turn, None
        if turn is not None:
            self._read_until(math.inf)
            # What the MCP SDK held is still there: its closed sessions end in reference cycles.
            # Quick, because run() in main.py took all that is loaded at startup out of this.
            gc.collect()
            await turn.__aexit__(None, None, None)

    async def end(self) -> None:
        self._ended = True
        await self.give_back()

    def _read_until(self, time: float) -> None:
        self.reads_until = time
        for reading in self.readings:
            reading.set_deadline()


class Reading:
    """One exchange with a server, which can have several responses, also at the same time."""

    def __init__(self, stay: Stay, largest: int) -> None:
        self._stay = stay
        self._largest = largest
        self._responses: list[Response] = []
        self._scope = anyio.CancelScope()
        self._deadline = self._scope.deadline
        self._asking = anyio.Lock()
        self._has_room = False
        stay.readings.add(self)

    @property
    def unpacked(self) -> int:
        return sum(response.size.total for response in self._responses)

    def within(self, scope: anyio.CancelScope) -> None:
        """The scope of the whole exchange. It ends sooner while the request has a turn."""
        self._scope, self._deadline = scope, scope.deadline
        self.set_deadline()

    def set_deadline(self) -> None:
        self._scope.deadline = min(self._deadline, self._stay.reads_until)

    def response(self) -> "Response":
        response = Response(self)
        self._responses.append(response)
        return response

    async def make_room(self) -> None:
        if self.unpacked > self._largest:
            raise NoRoomError(f"answer over {self._largest // MIB} MiB once unpacked")
        if self._needs_a_turn():
            async with self._asking:
                if not self._has_room:
                    await self._get_room()

    async def leave_room(self) -> None:
        if self._has_room and not self._needs_a_turn():
            self._let_the_next_one_in()
            await self._stay.give_back()

    def end(self) -> None:
        self._stay.readings.discard(self)
        self._stay.kept += self.unpacked
        self._let_the_next_one_in()

    def _needs_a_turn(self) -> bool:
        return self._stay.kept + self.unpacked > SMALL_ANSWERS

    async def _get_room(self) -> None:
        await self._stay.one_at_a_time.acquire()
        self._has_room = True
        try:
            await self._stay.take_turn()
        except NoTurnError as error:
            raise NoRoomError(f"no room for a large answer: {error}") from error

    def _let_the_next_one_in(self) -> None:
        if self._has_room:
            self._has_room = False
            self._stay.one_at_a_time.release()


class Response:
    def __init__(self, reading: Reading) -> None:
        self.size = UnpackedSize()
        self._reading = reading

    async def take_in(self, json: bytes) -> None:
        """Before the reader gets these bytes. Waits if there is no room yet. Raises
        NoRoomError."""
        self.size.add(json)
        await self._reading.make_room()

    async def start_again(self, json: bytes) -> None:
        """The reader has dropped all it got of this response, except these last bytes."""
        self.size = UnpackedSize()
        self.size.add(json)
        await self._reading.leave_room()
