"""The MCP aggregator's use case: every tool call is decided, audited, then forwarded.

    check name and size ─► decide (Cedar) ─► check the definition ─► audit "tool.call.decided"
        ─► denied, or the tool's definition is not approved or lacks an argument → refusal
        ─► needs approval → held until a human decides ─► audit "tool.call.approval"
              ├► approved → check the definition, policy, key and client again → upstream
              │                                                       ─► audit the outcome
              └► rejected / expired → refusal
        └► allowed → upstream ─► audit the outcome

A result goes to the client without the credentials found in it (result_check.py).

The decision is written to the audit chain *before* the call runs; if that write fails, the
call doesn't run and the client gets an error result. Once the call has been sent, the client
hears what is known about it even if the outcome can't be audited: reporting a failure would
invite a retry of a call that already happened. The outcome is one of

    tool.call.completed        the upstream answered
    tool.call.failed           the call was never sent
    tool.call.outcome_unknown  it was sent, or may have been, without a usable answer
"""

import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from typing import Any

import anyio

from llm_gateway.approvals.hold import ApprovalHold
from llm_gateway.approvals.model import ApprovalStatus
from llm_gateway.approvals.ports import ApprovalUnavailableError, TooManyPendingError
from llm_gateway.audit.chain import UnauditableEventError
from llm_gateway.audit.log import AuditLog
from llm_gateway.audit.ports import AuditUnavailableError
from llm_gateway.limits.turns import NoTurnError, TenantTurns
from llm_gateway.policy.model import Decision, ToolCall
from llm_gateway.policy.ports import PolicyEngine
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.definition_check import (
    CheckedTool,
    DefinitionCheck,
    Refusal,
    unavailable,
)
from llm_gateway.tools.held_check import NO_KEY, Caller, refusal_after_approval
from llm_gateway.tools.model import (
    ArgumentsTooLargeError,
    OutcomeUnknownError,
    ToolLimits,
    ToolResult,
    ToolSpec,
    UnknownToolError,
    UpstreamUnavailableError,
    split_qualified_name,
)
from llm_gateway.tools.ports import UpstreamServers
from llm_gateway.tools.result_check import check_result

logger = logging.getLogger(__name__)

AUDIT_UNAVAILABLE = "The audit log is unavailable, so the call was not made."
APPROVALS_UNAVAILABLE = "Approvals are unavailable, so the call was not made."
POLICY_BUSY = "Policy checks are busy, so the call was not made. Retry in a few seconds."
_AUDIT_FAILURES = (AuditUnavailableError, UnauditableEventError)
DEFAULT_LIMITS = ToolLimits()
_AUDITED_NAME_CHARS = 200  # a rejected name is client input of any length


class ToolGateway:
    def __init__(
        self,
        upstreams: UpstreamServers,
        definitions: DefinitionCheck,
        policy: PolicyEngine,
        audit: AuditLog,
        limits: ToolLimits = DEFAULT_LIMITS,
        hold: ApprovalHold | None = None,  # None: calls needing approval are refused
        policy_now: PolicyEngine | None = None,  # judges approved calls again; None: `policy`
        policy_turns: TenantTurns | None = None,
    ) -> None:
        self._upstreams = upstreams
        self._definitions = definitions
        self._policy = policy
        self._policy_now = policy_now or policy
        self._audit = audit
        self._limits = limits
        self._hold = hold
        # One decision at a time. Parsing SQL holds the GIL, so a second thread decides nothing
        # sooner and only slows the event loop: see docs/design/13.
        self._policy_turns = policy_turns or TenantTurns(at_once=1)

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        """Raises PinsUnavailableError."""
        return await self._definitions.approved_tools(tenant)

    async def call(
        self,
        tenant: Tenant,
        qualified_name: str,
        arguments: Mapping[str, Any],
        client: Caller = NO_KEY,  # a held call needs to know who waits for it, with which key
    ) -> ToolResult:
        try:
            return await self._governed_call(tenant, qualified_name, arguments, client)
        except _AUDIT_FAILURES as error:
            logger.error("tool call %s not made, audit failed: %s", qualified_name, error)
            return ToolResult.error(AUDIT_UNAVAILABLE)

    async def _governed_call(
        self, tenant: Tenant, qualified_name: str, arguments: Mapping[str, Any], client: Caller
    ) -> ToolResult:
        deadline = anyio.current_time() + self._limits.answer_within_s
        try:
            call = self._checked_call(tenant, qualified_name, arguments)
        except (UnknownToolError, ArgumentsTooLargeError) as error:
            await self._audit.record(
                tenant.id,
                "tool.call.rejected",
                {"tool": qualified_name[:_AUDITED_NAME_CHARS], "reason": str(error)},
            )
            return ToolResult.error(str(error))
        # Off the event loop: deriving facts parses SQL, which takes a while on big inputs.
        try:
            async with self._policy_turns.turn(tenant.id):
                decision = await anyio.to_thread.run_sync(self._policy.decide, call)
        except NoTurnError:  # not audited, like any refusal of a call that was never judged
            return ToolResult.error(POLICY_BUSY)
        # After the policy: only the audit record comes between this check and the call.
        checked = (
            await self._definitions.on_file(call)
            if decision.decision is Decision.DENY
            else await self._definitions.check(tenant, call, _left(deadline))
        )
        await self._audit.record(
            tenant.id,
            "tool.call.decided",
            {
                "tool": qualified_name,
                "arguments": dict(arguments),
                "decision": decision.decision.value,
                "reasons": list(decision.reasons),
                **checked.evidence,
            },
        )
        if decision.decision is Decision.DENY:
            return ToolResult.error(f"Denied by policy: {', '.join(decision.reasons)}")
        if checked.refusal is not None:
            return await self._not_sent(tenant, call, checked.refusal)
        if decision.decision is Decision.REQUIRE_APPROVAL:
            return await self._held(tenant, call, decision.reasons, client, deadline, checked)
        return await self._forward(tenant, call, deadline)

    async def _held(
        self,
        tenant: Tenant,
        call: ToolCall,
        reasons: Sequence[str],
        client: Caller,
        deadline: float,
        checked: CheckedTool,
    ) -> ToolResult:
        if self._hold is None:
            return ToolResult.error("This call needs a human's approval, which isn't set up.")
        try:
            # Whatever came before the hold (a slow check) comes off the wait, not off the call.
            within_s = _left(deadline) - self._limits.held_call_s
            with client.parked():
                approval = await self._hold.wait(call, reasons, client, within_s)
        except TooManyPendingError:
            return ToolResult.error("Too many calls are already waiting for approval.")
        except ApprovalUnavailableError as error:
            logger.error("tool call %s not made, approvals failed: %s", call.qualified_name, error)
            return ToolResult.error(APPROVALS_UNAVAILABLE)
        # On the chain before anything runs, like the policy decision.
        await self._audit.record(
            tenant.id,
            "tool.call.approval",
            {
                "tool": call.qualified_name,
                "approval_id": str(approval.id),
                "status": approval.status.value,
                "decided_by": approval.decided_by,
                "note": approval.note,
                "definition_sha256": checked.fingerprint,
            },
        )
        if approval.status is ApprovalStatus.APPROVED:
            # What was judged before the wait is judged again here, in the time that is left.
            now = await self._definitions.check_again(tenant, call, checked, _left(deadline))
            if now.refusal is not None:
                return await self._not_sent(tenant, call, now.refusal, now.evidence)
            refusal = await refusal_after_approval(
                self._policy_now, self._policy_turns, call, reasons, client, _left(deadline)
            )
            if refusal is not None:
                return await self._not_sent(tenant, call, refusal)
            return await self._forward(tenant, call, deadline)
        if approval.status is ApprovalStatus.REJECTED:
            why = f": {approval.note}" if approval.note else ""
            return ToolResult.error(f"Rejected by {approval.decided_by}{why}")
        if approval.status is ApprovalStatus.ABANDONED:
            return ToolResult.error("The call was abandoned: its client stopped waiting.")
        waited_s = (approval.expires_at - approval.requested_at).total_seconds()
        return ToolResult.error(f"Nobody approved this call within {round(waited_s, 1):g} seconds.")

    def _checked_call(
        self, tenant: Tenant, qualified_name: str, arguments: Mapping[str, Any]
    ) -> ToolCall:
        server, tool = split_qualified_name(qualified_name)
        size = _json_size(arguments)
        if size > self._limits.max_argument_bytes:
            raise ArgumentsTooLargeError(
                f"arguments are {size} bytes; the limit is {self._limits.max_argument_bytes}"
            )
        return ToolCall(tenant.id, tenant.name, server, tool, arguments)

    async def _forward(self, tenant: Tenant, call: ToolCall, deadline: float) -> ToolResult:
        # Waiting for approval has used some of the client's time: the call gets the rest.
        try:
            result = await self._upstreams.call(
                tenant, call.server, call.tool, call.arguments, _left(deadline)
            )
        except (UnknownToolError, UpstreamUnavailableError) as error:
            return await self._not_sent(tenant, call, unavailable(call, str(error)))
        except OutcomeUnknownError as error:
            logger.warning("tool call %s may have run: %s", call.qualified_name, error)
            await self._record_outcome(
                tenant,
                call,
                "tool.call.outcome_unknown",
                {"error": str(error), "may_have_run": True},
            )
            return ToolResult.error(
                f"{call.qualified_name} may have run: the call was sent, but no usable answer "
                f"came back ({error}). Check whether it took effect before calling it again."
            )
        fingerprint = result_fingerprint(result)  # of what the server sent, always
        withheld = fingerprint["result_bytes"] > self._limits.max_result_bytes
        outcome = {"is_error": result.is_error, "withheld": withheld} | fingerprint
        if withheld:
            # Let go of the large one here, before the wait for the database.
            result = ToolResult.error(
                f"{call.qualified_name} returned {fingerprint['result_bytes']} bytes; "
                f"the limit is {self._limits.max_result_bytes}."
            )
        else:
            # Off the event loop: a large result takes a while.
            checked = await anyio.to_thread.run_sync(check_result, result)
            result = checked.result
            # A list: the chain's redaction would hide a count under a key like "gateway token".
            outcome["replaced"] = [
                {"kind": kind, "count": count} for kind, count in checked.replaced.items()
            ]
        await self._record_outcome(tenant, call, "tool.call.completed", outcome)
        return result

    async def _not_sent(
        self,
        tenant: Tenant,
        call: ToolCall,
        refusal: Refusal,
        evidence: Mapping[str, Any] | None = None,
    ) -> ToolResult:
        logger.warning("tool call %s not sent: %s", call.qualified_name, refusal.cause)
        details = {"error": refusal.cause, **(evidence or {})}
        await self._record_outcome(tenant, call, "tool.call.failed", details)
        return ToolResult.error(refusal.message)

    async def _record_outcome(
        self, tenant: Tenant, call: ToolCall, action: str, details: dict[str, Any]
    ) -> None:
        try:
            await self._audit.record(tenant.id, action, {"tool": call.qualified_name} | details)
        except _AUDIT_FAILURES as error:
            # The decision is on the chain; only the outcome is missing.
            logger.error("%s of %s not audited: %s", action, call.qualified_name, error)


def result_fingerprint(result: ToolResult) -> dict[str, Any]:
    """The result itself may be large or sensitive; the chain keeps its size and SHA-256,
    which is enough to prove later what was returned."""
    payload = json.dumps(
        {
            "content": list(result.content),
            "is_error": result.is_error,
            "structured": result.structured_content,
        },
        sort_keys=True,
        default=str,
    ).encode()
    return {"result_bytes": len(payload), "result_sha256": hashlib.sha256(payload).hexdigest()}


def _left(deadline: float) -> float:
    return deadline - anyio.current_time()


def _json_size(arguments: Mapping[str, Any]) -> int:
    return len(json.dumps(arguments, default=str).encode())
