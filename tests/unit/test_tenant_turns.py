"""TenantTurns: who works next when several tenants want the same scarce thing."""

from uuid import UUID

import anyio
import pytest

from llm_gateway.limits.turns import NoTurnError, TenantTurns

pytestmark = pytest.mark.anyio

NOISY, QUIET, OTHER = UUID(int=1), UUID(int=2), UUID(int=3)


class Crowd:
    """Work that starts when it gets its turn, and ends when the test says so."""

    def __init__(self, turns: TenantTurns, tasks: anyio.abc.TaskGroup) -> None:
        self._turns, self._tasks = turns, tasks
        self.started: list[UUID] = []
        self.refused: list[UUID] = []
        self._endings: dict[UUID, list[anyio.Event]] = {}

    async def arrives(self, *tenants: UUID) -> None:
        for tenant in tenants:
            self._tasks.start_soon(self._work, tenant)
            await anyio.wait_all_tasks_blocked()

    async def ends(self, tenant: UUID) -> None:
        self._endings[tenant].pop(0).set()
        await anyio.wait_all_tasks_blocked()

    async def _work(self, tenant: UUID) -> None:
        try:
            async with self._turns.turn(tenant):
                self.started.append(tenant)
                ending = anyio.Event()
                self._endings.setdefault(tenant, []).append(ending)
                await ending.wait()
        except NoTurnError:
            self.refused.append(tenant)


async def test_a_quiet_tenant_waits_for_the_work_in_progress_not_for_the_noisy_ones_queue() -> None:
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(TenantTurns(at_once=1), tasks)
        await crowd.arrives(NOISY, NOISY, NOISY, NOISY, QUIET)
        assert crowd.started == [NOISY]

        await crowd.ends(NOISY)

        assert crowd.started == [NOISY, QUIET]
        tasks.cancel_scope.cancel()


async def test_waiting_tenants_take_turns_and_each_ones_work_keeps_its_order() -> None:
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(TenantTurns(at_once=1, clock=lambda: 0.0), tasks)
        await crowd.arrives(NOISY, NOISY, NOISY, QUIET, QUIET, OTHER)

        for tenant in (NOISY, QUIET, OTHER, NOISY, QUIET, NOISY):
            await crowd.ends(tenant)

    assert crowd.started == [NOISY, QUIET, OTHER, NOISY, QUIET, NOISY]


async def test_many_quick_calls_do_not_each_wait_for_a_slow_one_of_another_tenant() -> None:
    now = 0.0
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(TenantTurns(at_once=1, clock=lambda: now), tasks)
        await crowd.arrives(NOISY, NOISY, NOISY, QUIET, QUIET, QUIET)
        for tenant, took_s in ((NOISY, 10), (QUIET, 1), (QUIET, 1), (QUIET, 1), (NOISY, 10)):
            now += took_s
            await crowd.ends(tenant)
        await crowd.ends(NOISY)

    assert crowd.started == [NOISY, QUIET, QUIET, QUIET, NOISY, NOISY]


async def test_a_slow_tenant_that_sends_one_call_at_a_time_gets_no_better_place() -> None:
    now = 0.0
    turns = TenantTurns(at_once=1, clock=lambda: now)
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(turns, tasks)
        await crowd.arrives(NOISY, QUIET, QUIET, QUIET)
        now += 10
        await crowd.ends(NOISY)
        await crowd.arrives(NOISY)  # back at once, with nothing waiting in between
        for _ in range(3):
            now += 1
            await crowd.ends(QUIET)
        await crowd.ends(NOISY)

    assert crowd.started == [NOISY, QUIET, QUIET, QUIET, NOISY]
    assert turns.tenants == 0


async def test_being_quiet_saves_no_time_up() -> None:
    now = 0.0
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(TenantTurns(at_once=1, clock=lambda: now), tasks)
        await crowd.arrives(NOISY, NOISY, NOISY, NOISY)
        for _ in range(2):
            now += 10
            await crowd.ends(NOISY)
        await crowd.arrives(QUIET, QUIET)  # had nothing while the other used 20 s
        for tenant in (NOISY, QUIET, NOISY, QUIET):
            now += 10
            await crowd.ends(tenant)

    assert crowd.started == [NOISY, NOISY, NOISY, QUIET, NOISY, QUIET]


async def test_one_tenant_only_has_so_many_turns_while_others_start_at_once() -> None:
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(TenantTurns(per_tenant=2), tasks)

        await crowd.arrives(NOISY, NOISY, NOISY, NOISY, QUIET)

        assert crowd.started == [NOISY, NOISY, QUIET]
        tasks.cancel_scope.cancel()


async def test_past_its_longest_queue_a_tenant_is_refused_at_once_and_others_are_not() -> None:
    refusals: list[None] = []
    turns = TenantTurns(at_once=1, max_waiting=2, on_refused=lambda: refusals.append(None))
    async with anyio.create_task_group() as tasks:
        crowd = Crowd(turns, tasks)

        await crowd.arrives(NOISY, NOISY, NOISY, NOISY, QUIET)

        assert (crowd.refused, len(refusals)) == ([NOISY], 1)
        tasks.cancel_scope.cancel()


async def test_waiting_ends_at_the_deadline_and_leaves_nothing_behind() -> None:
    turns = TenantTurns(at_once=1, wait_s=0.01)
    async with turns.turn(NOISY):
        with anyio.fail_after(2), pytest.raises(NoTurnError):
            async with turns.turn(QUIET):
                pass

    assert turns.tenants == 0


async def test_work_cancelled_while_waiting_or_running_gives_its_turn_on() -> None:
    turns = TenantTurns(at_once=1)
    async with anyio.create_task_group() as rest:
        crowd = Crowd(turns, rest)
        async with anyio.create_task_group() as cancelled:
            await Crowd(turns, cancelled).arrives(NOISY, NOISY)
            await crowd.arrives(QUIET)
            cancelled.cancel_scope.cancel()
        await anyio.wait_all_tasks_blocked()

        assert crowd.started == [QUIET]
        await crowd.ends(QUIET)

    assert turns.tenants == 0


async def test_work_that_fails_gives_its_turn_back() -> None:
    turns = TenantTurns(at_once=1)
    with pytest.raises(ValueError, match="broken"):
        async with turns.turn(NOISY):
            raise ValueError("broken")

    with anyio.fail_after(2):
        async with turns.turn(QUIET):
            assert turns.tenants == 1  # only the one at work is remembered
