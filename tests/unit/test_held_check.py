"""An approved call is judged again before it is sent: its key, the policy, its client."""

import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

import anyio
import pytest

from llm_gateway.approvals.desk import ApprovalDesk
from llm_gateway.approvals.hold import ApprovalHold, HoldSettings
from llm_gateway.audit.log import AuditLog
from llm_gateway.limits.turns import TenantTurns
from llm_gateway.policy.model import Decision, PolicyDecision, ToolCall
from llm_gateway.tools.gateway import ToolGateway
from llm_gateway.tools.held_check import NO_KEY, Caller
from llm_gateway.tools.model import ToolLimits, ToolResult
from tests.support.approvals import FakeCaller, InMemoryApprovalStore
from tests.support.in_memory_audit_store import InMemoryAuditStore
from tests.unit.test_tool_gateway import ACME, MOVE, OK, FakeUpstreams, FixedPolicy, trusting

pytestmark = pytest.mark.anyio

ASKED = PolicyDecision(Decision.REQUIRE_APPROVAL, ("big-move", "fs-move"))


class ChangingPolicy:
    def __init__(self) -> None:
        self.answer = ASKED

    def decide(self, call: ToolCall) -> PolicyDecision:
        return self.answer


class HeldCall:
    """One call that `dana` approves, after `meanwhile` has happened."""

    def __init__(self, limits: ToolLimits | None = None, turns: TenantTurns | None = None) -> None:
        self.caller = FakeCaller()
        self.policy_now = ChangingPolicy()
        self.upstreams = FakeUpstreams()
        self.audit = InMemoryAuditStore()
        self._approvals = InMemoryApprovalStore()
        self._gateway = ToolGateway(
            self.upstreams,
            trusting(self.upstreams),
            FixedPolicy(ASKED.decision, *ASKED.reasons),
            AuditLog(self.audit),
            limits or ToolLimits(),
            hold=ApprovalHold(self._approvals, HoldSettings(timeout_s=1, poll_s=0.001)),
            policy_now=self.policy_now,
            policy_turns=turns,
        )

    async def approved_after(
        self, meanwhile: Callable[[], None], caller: Caller | None = None
    ) -> ToolResult:
        results: list[ToolResult] = []

        async def call() -> None:
            who = caller or self.caller
            results.append(await self._gateway.call(ACME, "fs__move_file", MOVE, who))

        with anyio.fail_after(2):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(call)
                await self._approvals.held.wait()
                meanwhile()
                [approval] = self._approvals.approvals.values()
                await ApprovalDesk(self._approvals).approve(approval.id, "dana")
        return results[0]

    async def refusal(self, meanwhile: Callable[[], None]) -> tuple[str, str]:
        """What the client and the audit chain were told about a call that was not sent."""
        result = await self.approved_after(meanwhile)
        assert result.is_error and self.upstreams.calls == []
        records = [json.loads(r.payload) async for r in self.audit.records(ACME.id, 100)]
        assert [r["action"] for r in records] == [
            "tool.call.decided", "tool.call.approval", "tool.call.failed"
        ]  # fmt: skip
        assert records[1]["details"]["status"] == "approved"
        details: dict[str, Any] = records[2]["details"]
        assert set(details) == {"tool", "error"}
        return str(result.content[0]["text"]), str(details["error"])


async def test_an_approved_call_runs_when_nothing_changed() -> None:
    held = HeldCall()

    assert await held.approved_after(lambda: None) == OK
    assert held.upstreams.calls == [("fs", "move_file", MOVE)]


async def test_a_call_whose_key_was_revoked_while_it_waited_is_not_sent() -> None:
    held = HeldCall()

    told, cause = await held.refusal(lambda: setattr(held.caller, "valid", False))

    assert told == "The API key of this call is no longer valid. The call was not sent."
    assert cause == "the API key is no longer valid"


async def test_a_call_is_not_sent_when_its_key_cannot_be_checked() -> None:
    held = HeldCall()

    told, cause = await held.refusal(lambda: setattr(held.caller, "store_down", True))

    assert told == "The API key can't be checked right now. The call was not sent."
    assert cause == "the API key could not be checked: tenant store unavailable"


async def test_the_policy_check_after_the_approval_takes_a_turn_like_the_first_one() -> None:
    turns = TenantTurns(at_once=1, max_waiting=0)
    held = HeldCall(turns=turns)

    async def another_tenants_decision() -> None:
        async with turns.turn(UUID(int=2)):
            await anyio.sleep_forever()

    async with anyio.create_task_group() as others:

        def meanwhile() -> None:
            others.start_soon(another_tenants_decision)

        told, cause = await held.refusal(meanwhile)
        others.cancel_scope.cancel()

    assert told == "Policy checks are busy. The call was not sent."
    assert cause.startswith("no policy check after the approval")


async def test_a_held_call_without_a_key_to_check_is_not_sent() -> None:
    held = HeldCall()

    result = await held.approved_after(lambda: None, caller=NO_KEY)

    assert result.is_error and held.upstreams.calls == []


async def test_a_call_the_policy_now_denies_is_not_sent() -> None:
    held = HeldCall()
    frozen = PolicyDecision(Decision.DENY, ("incident-freeze",))

    told, cause = await held.refusal(lambda: setattr(held.policy_now, "answer", frozen))

    assert told == "Denied by policy: incident-freeze. The call was not sent."
    assert cause == "denied by the policy after the approval: incident-freeze"


async def test_an_approval_does_not_cover_a_reason_the_person_was_not_shown() -> None:
    held = HeldCall()
    more = PolicyDecision(Decision.REQUIRE_APPROVAL, ("fs-move", "production-data"))

    told, cause = await held.refusal(lambda: setattr(held.policy_now, "answer", more))

    assert "needs a new approval" in told and "The call was not sent." in told
    assert cause == "approval needed for a new reason: production-data"


@pytest.mark.parametrize(
    "looser",
    [
        PolicyDecision(Decision.REQUIRE_APPROVAL, ("fs-move",)),
        PolicyDecision(Decision.ALLOW, ("moves-are-fine",)),
    ],
)
async def test_an_approval_still_counts_when_the_policy_now_asks_for_less(
    looser: PolicyDecision,
) -> None:
    held = HeldCall()

    assert await held.approved_after(lambda: setattr(held.policy_now, "answer", looser)) == OK


async def test_a_call_whose_client_left_after_the_approval_is_not_sent() -> None:
    held = HeldCall()

    async def leaves_during_the_last_check() -> bool:
        held.caller.left = True
        return True

    _, cause = await held.refusal(
        lambda: setattr(held.caller, "key_still_valid", leaves_during_the_last_check)
    )

    assert cause == "the client left after the approval"


async def test_a_slow_check_ends_with_the_time_the_client_waits() -> None:
    held = HeldCall(ToolLimits(answer_within_s=0.4, held_call_s=0.2))
    started = anyio.current_time()

    told, cause = await held.refusal(lambda: setattr(held.caller, "answers_after_s", 10))

    assert anyio.current_time() - started < 1
    assert told == "The checks before sending took too long. The call was not sent."
    assert cause == "the checks after the approval ran out of time"


async def test_the_key_is_checked_after_everything_that_can_be_slow() -> None:
    # The server chooses how long its answer about the definition takes.
    held, order = HeldCall(), list[str]()
    noted: list[tuple[object, str, Callable[..., Any]]] = [
        (held.upstreams, "tools_of", held.upstreams.tools_of),
        (held.policy_now, "decide", held.policy_now.decide),
        (held.caller, "key_still_valid", held.caller.key_still_valid),
        (held.upstreams, "call", held.upstreams.call),
    ]

    def noting(name: str, method: Callable[..., Any]) -> Callable[..., Awaitable[Any] | Any]:
        def run(*args: Any) -> Any:
            order.append(name)
            return method(*args)

        return run

    for owner, name, method in noted:
        setattr(owner, name, noting(name, method))

    await held.approved_after(lambda: None)

    assert order == ["tools_of", "tools_of", "decide", "key_still_valid", "call"]
