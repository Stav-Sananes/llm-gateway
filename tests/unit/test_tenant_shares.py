"""TenantShares: no tenant can take every place that running tool calls share."""

from uuid import UUID

import pytest

from llm_gateway.approvals.ports import TooManyPendingError
from llm_gateway.http.admission import Admission, AdmissionLimits, AtCapacityError, LoopLag
from llm_gateway.http.tenant_shares import OverShareError, Place, TenantShares

NOISY, QUIET = UUID(int=1), UUID(int=2)


def shares_of(total: int, refusals: list[str] | None = None, lag_s: float = 0.0) -> TenantShares:
    lag = LoopLag()
    lag.lag_s = lag_s
    log = refusals if refusals is not None else []
    door = Admission(lag, AdmissionLimits(max_loop_lag_s=0.1), lambda: log.append("lag"))
    return TenantShares(door, total, on_refused=log.append)


def fill(shares: TenantShares, tenant: UUID) -> list[Place]:
    """Everything this tenant can get."""
    places: list[Place] = []
    while True:
        try:
            places.append(shares.admit(tenant))
        except AtCapacityError:
            return places


def test_a_lone_tenant_gets_half_the_places_and_a_newcomer_still_gets_in() -> None:
    shares = shares_of(8)

    assert len(fill(shares, NOISY)) == 4
    shares.admit(QUIET)


def test_eight_greedy_tenants_still_leave_room_for_another() -> None:
    shares = shares_of(256)
    for n in range(100, 108):
        fill(shares, UUID(int=n))

    shares.admit(QUIET)


def test_whoever_came_first_gets_no_more_until_the_shares_are_even() -> None:
    shares = shares_of(9)
    early = fill(shares, NOISY)
    late = fill(shares, QUIET)
    assert (len(early), len(late)) == (5, 2)

    early.pop().release()
    with pytest.raises(OverShareError):
        shares.admit(NOISY)
    shares.admit(QUIET)


def test_a_tenant_over_its_share_is_told_apart_from_a_full_gateway() -> None:
    refusals: list[str] = []
    shares = shares_of(2, refusals)
    shares.admit(NOISY)

    with pytest.raises(OverShareError) as over:
        shares.admit(NOISY)
    shares.admit(QUIET)
    with pytest.raises(AtCapacityError) as full:
        shares.admit(UUID(int=3))

    assert over.value.retry_after_s in {1, 2, 3}
    assert not isinstance(full.value, OverShareError)
    assert refusals == ["tenant_share", "tool_call"]


def test_a_released_place_is_free_again_once_and_a_quiet_tenant_is_forgotten() -> None:
    shares = shares_of(2)
    place = shares.admit(NOISY)

    place.release()
    place.release()  # a second release frees nothing more

    assert shares.tenants == 0
    assert len(fill(shares, NOISY)) == 1


def test_a_call_that_waits_for_a_person_takes_no_place_from_running_calls() -> None:
    shares = shares_of(4)
    held = shares.admit(NOISY)

    with held.parked():
        assert len(fill(shares, NOISY)) == 2  # the same as with nothing held


def test_an_approved_call_always_gets_its_place_back() -> None:
    shares = shares_of(2)
    held = shares.admit(NOISY)
    with held.parked():
        others = [shares.admit(NOISY), shares.admit(QUIET)]  # full

    with pytest.raises(AtCapacityError):
        shares.admit(UUID(int=3))
    for place in (held, *others):
        place.release()
    assert shares.tenants == 0


def test_waiting_calls_are_shared_out_too_so_one_tenant_cannot_take_them_all() -> None:
    refusals: list[str] = []
    shares = shares_of(2, refusals)
    first, second = shares.admit(NOISY), shares.admit(QUIET)

    with first.parked():
        more = shares.admit(NOISY)
        with pytest.raises(TooManyPendingError), more.parked():
            pass
        with second.parked():
            pass
        more.release()

    assert refusals == ["held_call"]


def test_while_the_loop_runs_late_nobody_is_admitted() -> None:
    shares = shares_of(8, lag_s=0.25)

    with pytest.raises(AtCapacityError):
        shares.admit(QUIET)
    assert shares.tenants == 0
