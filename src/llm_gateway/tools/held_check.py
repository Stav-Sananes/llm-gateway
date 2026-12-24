"""The last check of an approved call: what was true when it arrived may have changed while it
waited for a person.

Its order keeps the gap before sending small. The policy can take a while on big arguments, so
it comes first, and the key after it. Whether the client is still there costs nothing to ask,
so that comes last.
"""

from collections.abc import Awaitable, Sequence
from typing import Protocol

import anyio

from llm_gateway.approvals.hold import PatientWaiter, Waiter
from llm_gateway.limits.turns import NoTurnError, TenantTurns
from llm_gateway.policy.model import Decision, ToolCall
from llm_gateway.policy.ports import PolicyEngine
from llm_gateway.tenancy.ports import TenantStoreUnavailableError
from llm_gateway.tools.definition_check import Refusal


class Caller(Waiter, Protocol):
    """The client of a call, and the API key it came with."""

    def key_still_valid(self) -> Awaitable[bool]:
        """Asked of the store, never of a cache. Raises TenantStoreUnavailableError."""
        ...


class _NoKey(PatientWaiter):
    async def key_still_valid(self) -> bool:
        return False


NO_KEY = _NoKey()  # nothing to check later, so a call that is held never runs


async def refusal_after_approval(
    policy: PolicyEngine,
    turns: TenantTurns,  # the same as for the first decision: both parse SQL
    call: ToolCall,
    approved_for: Sequence[str],
    caller: Caller,
    within_s: float,
) -> Refusal | None:
    """Why this approved call must not be sent, or None. `approved_for` are the policy's
    reasons that the person saw."""
    try:
        with anyio.fail_after(within_s):
            refusal = await _policy_refusal(policy, turns, call, approved_for)
            if refusal is None and not await caller.key_still_valid():
                refusal = _refusal(
                    "the API key is no longer valid",
                    "The API key of this call is no longer valid.",
                )
    except TenantStoreUnavailableError:
        return _refusal(
            "the API key could not be checked: tenant store unavailable",
            "The API key can't be checked right now.",
        )
    except TimeoutError:
        return _refusal(
            "the checks after the approval ran out of time",
            "The checks before sending took too long.",
        )
    if refusal is None and caller.has_left():
        return _refusal("the client left after the approval", "The client left.")
    return refusal


async def _policy_refusal(
    policy: PolicyEngine, turns: TenantTurns, call: ToolCall, approved_for: Sequence[str]
) -> Refusal | None:
    try:
        async with turns.turn(call.tenant_id):
            # In a thread, like the first decision. Abandoned when the time is up: it changes
            # nothing.
            now = await anyio.to_thread.run_sync(policy.decide, call, abandon_on_cancel=True)
    except NoTurnError as error:
        return _refusal(f"no policy check after the approval: {error}", "Policy checks are busy.")
    if now.decision is Decision.DENY:
        reasons = ", ".join(now.reasons)
        return _refusal(
            f"denied by the policy after the approval: {reasons}", f"Denied by policy: {reasons}."
        )
    new = sorted(set(now.reasons) - set(approved_for))
    if now.decision is Decision.REQUIRE_APPROVAL and new:
        return _refusal(
            f"approval needed for a new reason: {', '.join(new)}",
            "The policy changed while the call waited, and the call needs a new approval.",
        )
    return None


def _refusal(cause: str, message: str) -> Refusal:
    return Refusal(cause, f"{message} The call was not sent.")
