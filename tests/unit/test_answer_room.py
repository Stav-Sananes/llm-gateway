"""AnswerRoom: large answers wait for room in memory, and small ones never do."""

import json
import random
from contextlib import suppress
from uuid import UUID

import anyio
import anyio.lowlevel
import pytest

from llm_gateway.limits.answer_room import (
    LARGE_AT_ONCE,
    SMALL_ANSWERS,
    AnswerRoom,
    NoRoomError,
    Reading,
    UnpackedSize,
)

pytestmark = pytest.mark.anyio

TENANTS = [UUID(int=n) for n in range(1, 9)]
ONE, OTHER = TENANTS[:2]


def text(unpacked: int) -> bytes:
    """Plain text, which takes four times its size."""
    return b"x" * (unpacked // 4)


SMALL = text(4000)
LARGE = text(SMALL_ANSWERS + 4)


class Large:
    """A request with a large answer, which stays until the test says so."""

    def __init__(self, room: AnswerRoom, tenant: UUID, tasks: anyio.abc.TaskGroup) -> None:
        self.has_room = False
        self.refusal: str | None = None
        self._room, self._tenant = room, tenant
        self._done = anyio.Event()
        tasks.start_soon(self._run)

    async def _run(self) -> None:
        try:
            async with self._room.stay(self._tenant), self._room.reading(self._tenant) as reading:
                await reading.response().take_in(LARGE)
                self.has_room = True
                await self._done.wait()
        except NoRoomError as error:
            self.refusal = str(error)

    async def ends(self) -> None:
        self._done.set()
        await anyio.wait_all_tasks_blocked()


async def test_only_a_few_large_answers_are_in_memory_and_the_next_one_waits_for_its_turn() -> None:
    room = AnswerRoom()
    async with anyio.create_task_group() as tasks:
        answers = [Large(room, tenant, tasks) for tenant in TENANTS[: LARGE_AT_ONCE + 1]]
        await anyio.wait_all_tasks_blocked()
        assert [a.has_room for a in answers] == [True] * LARGE_AT_ONCE + [False]

        await answers[0].ends()

        assert answers[-1].has_room
        tasks.cancel_scope.cancel()


async def test_one_tenant_has_one_large_answer_at_a_time_so_another_gets_in() -> None:
    room = AnswerRoom()
    async with anyio.create_task_group() as tasks:
        greedy = [Large(room, ONE, tasks) for _ in range(20)]
        other = Large(room, OTHER, tasks)
        await anyio.wait_all_tasks_blocked()

        assert sum(a.has_room for a in greedy) == 1
        assert other.has_room
        tasks.cancel_scope.cancel()


async def test_small_answers_do_not_wait_behind_large_ones() -> None:
    room = AnswerRoom()
    async with anyio.create_task_group() as tasks:
        for tenant in TENANTS:
            Large(room, tenant, tasks)
        await anyio.wait_all_tasks_blocked()

        with anyio.fail_after(1):
            async with room.reading(ONE) as reading:
                await reading.response().take_in(SMALL)
        tasks.cancel_scope.cancel()


async def test_an_answer_that_gets_no_room_in_time_is_refused_and_counted() -> None:
    refusals: list[None] = []
    room = AnswerRoom(on_refused=lambda: refusals.append(None), wait_s=0.01)
    async with anyio.create_task_group() as tasks:
        first, second = (Large(room, ONE, tasks) for _ in range(2))
        await anyio.sleep(0.05)

        assert first.has_room
        assert second.refusal == "no room for a large answer: no turn within 0.01 s"
        assert len(refusals) == 1
        tasks.cancel_scope.cancel()

    assert room.tenants == 0


async def test_an_answer_that_would_grow_too_large_is_refused_while_it_is_read() -> None:
    room = AnswerRoom(largest=2 * SMALL_ANSWERS)
    async with room.reading(ONE) as reading:
        await reading.response().take_in(LARGE)
        with pytest.raises(NoRoomError, match="answer over 1 MiB once unpacked"):
            await reading.response().take_in(LARGE)

    assert room.tenants == 0


async def test_a_server_that_sends_slowly_loses_its_turn_soon() -> None:
    room = AnswerRoom(read_within_s=0.02)
    with anyio.fail_after(5) as scope:
        async with room.reading(ONE) as reading:
            reading.within(scope)
            response = reading.response()
            await response.take_in(LARGE)
            assert scope.deadline <= anyio.current_time() + 0.02
            await response.start_again(b"")  # that was a message nobody keeps
            assert scope.deadline > anyio.current_time() + 1
            assert room.tenants == 0


async def test_a_message_that_is_dropped_does_not_free_the_room_of_an_earlier_response() -> None:
    room = AnswerRoom()
    async with room.reading(ONE) as reading:
        await reading.response().take_in(LARGE)  # one page of a list
        next_page = reading.response()
        await next_page.take_in(SMALL)
        await next_page.start_again(b"")

        assert reading.unpacked > SMALL_ANSWERS
        assert room.tenants == 1


async def test_a_silent_server_can_not_keep_the_turn_that_another_answer_took() -> None:
    room = AnswerRoom(read_within_s=0.02)

    async def list_from_a_silent_server(starts: anyio.Event) -> None:
        with anyio.move_on_after(60) as scope:
            async with room.reading(ONE) as reading:
                reading.within(scope)
                starts.set()
                await anyio.sleep_forever()

    with anyio.fail_after(2):
        async with room.stay(ONE), anyio.create_task_group() as tasks:
            before, after = anyio.Event(), anyio.Event()
            tasks.start_soon(list_from_a_silent_server, before)
            await before.wait()
            async with room.reading(ONE) as reading:
                await reading.response().take_in(LARGE)
            tasks.start_soon(list_from_a_silent_server, after)
            await after.wait()

    assert room.tenants == 0


async def test_a_turn_that_comes_after_the_request_is_over_is_given_back() -> None:
    room = AnswerRoom()
    refused = anyio.Event()

    async def still_reading(reading: Reading) -> None:
        with pytest.raises(NoRoomError, match="the request is over"):
            await reading.response().take_in(LARGE)
        refused.set()

    with anyio.fail_after(2):
        async with anyio.create_task_group() as tasks:
            first = Large(room, ONE, tasks)
            await anyio.wait_all_tasks_blocked()
            async with room.stay(ONE), room.reading(ONE) as reading:
                tasks.start_soon(still_reading, reading)
                await anyio.wait_all_tasks_blocked()
            await first.ends()
            await refused.wait()

    assert room.tenants == 0


async def test_the_answers_of_one_request_are_counted_together_and_kept_until_it_ends() -> None:
    room = AnswerRoom()
    half = text(SMALL_ANSWERS * 2 // 3)
    async with room.stay(ONE):
        async with room.reading(ONE) as reading:
            await reading.response().take_in(half)
        assert room.tenants == 0
        async with room.reading(ONE) as reading:
            await reading.response().take_in(half)
        assert room.tenants == 1

    assert room.tenants == 0


async def test_answers_dropped_early_give_their_room_back_before_the_request_ends() -> None:
    room = AnswerRoom()
    async with room.stay(ONE):
        async with room.stay(ONE), room.reading(ONE) as reading:
            await reading.response().take_in(LARGE)
        assert room.tenants == 0


async def test_two_large_answers_in_one_request_are_read_one_after_the_other() -> None:
    room = AnswerRoom()
    order: list[str] = []

    async def read(name: str) -> None:
        async with room.reading(ONE) as reading:
            await reading.response().take_in(LARGE)
            order.append(f"{name} starts")
            await anyio.lowlevel.checkpoint()
            order.append(f"{name} ends")

    with anyio.fail_after(2):
        async with room.stay(ONE), anyio.create_task_group() as tasks:
            tasks.start_soon(read, "a")
            tasks.start_soon(read, "b")

    assert order in (["a starts", "a ends", "b starts", "b ends"],
                     ["b starts", "b ends", "a starts", "a ends"])  # fmt: skip


async def test_two_responses_of_one_exchange_share_its_room() -> None:
    room = AnswerRoom()
    with anyio.fail_after(2):
        async with room.reading(ONE) as reading, anyio.create_task_group() as tasks:
            tasks.start_soon(reading.response().take_in, LARGE)
            tasks.start_soon(reading.response().take_in, LARGE)


@pytest.mark.parametrize("seed", range(40))
async def test_no_random_schedule_gets_stuck_breaks_the_limit_or_keeps_room(seed: int) -> None:
    """Requests with one to three servers, half-read answers, errors, cancels and timeouts."""
    chance = random.Random(seed)  # noqa: S311 - a repeatable schedule
    room = AnswerRoom(largest=3 * SMALL_ANSWERS, wait_s=0.02, read_within_s=0.01)
    in_memory: dict[object, UUID] = {}

    async def pause() -> None:
        await anyio.sleep(chance.choice([0, 0, 0.001, 0.003]))

    async def exchange(tenant: UUID, request: object) -> None:
        with anyio.move_on_after(chance.choice([0.002, 0.05, 1])) as scope:
            async with room.reading(tenant) as reading:
                reading.within(scope)
                for _ in range(chance.randint(1, 5)):
                    part = chance.choice([SMALL, LARGE])
                    await reading.response().take_in(part)
                    if reading.unpacked > SMALL_ANSWERS:
                        in_memory[request] = tenant
                        assert len(in_memory) <= LARGE_AT_ONCE
                        assert len(set(in_memory.values())) == len(in_memory)
                    await pause()
                    if chance.random() < 0.1:
                        raise ValueError("the server broke off")

    async def request(tenant: UUID) -> None:
        me = object()
        await pause()
        with anyio.CancelScope() as client:
            async with room.stay(tenant):
                try:
                    async with anyio.create_task_group() as servers:
                        if chance.random() < 0.2:
                            client.deadline = anyio.current_time() + 0.004  # it hangs up
                        for _ in range(chance.randint(1, 3)):
                            servers.start_soon(exchange_that_may_fail, tenant, me)
                    await pause()
                finally:
                    in_memory.pop(me, None)

    async def exchange_that_may_fail(tenant: UUID, me: object) -> None:
        with suppress(NoRoomError, ValueError):
            await exchange(tenant, me)

    with anyio.fail_after(10):
        async with anyio.create_task_group() as clients:
            for _ in range(40):
                clients.start_soon(request, chance.choice(TENANTS))

    assert room.tenants == 0
    with anyio.fail_after(1):  # all turns are free again
        async with anyio.create_task_group() as tasks:
            again = [Large(room, tenant, tasks) for tenant in TENANTS[:LARGE_AT_ONCE]]
            await anyio.wait_all_tasks_blocked()
            assert all(a.has_room for a in again)
            tasks.cancel_scope.cancel()


@pytest.mark.parametrize("cut", [7, 1000, 10**9])
def test_the_estimate_does_not_depend_on_how_the_bytes_arrive(cut: int) -> None:
    text = json.dumps([{"name": "שלום", "n": [1, 2]}] * 50).encode()
    size, whole = UnpackedSize(), UnpackedSize()
    whole.add(text)
    for start in range(0, len(text), cut):
        size.add(text[start : start + cut])

    assert size.total >= whole.total * 0.99


def test_a_late_wide_character_counts_for_all_the_text_before_it() -> None:
    size = UnpackedSize()
    size.add(b"x" * 1000)
    narrow = size.total
    size.add("😀".encode())

    assert size.total > 2 * narrow
