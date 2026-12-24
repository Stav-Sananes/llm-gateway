import json
import math
import threading
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

import anyio
import pytest

from llm_gateway.approvals.desk import ApprovalDesk
from llm_gateway.approvals.hold import ApprovalHold, HoldSettings
from llm_gateway.audit.log import AuditLog
from llm_gateway.audit.ports import AuditUnavailableError
from llm_gateway.audit.redaction import REDACTED
from llm_gateway.limits.turns import TenantTurns
from llm_gateway.policy.model import Decision, PolicyDecision, ToolCall
from llm_gateway.tenancy.keys import issue_key
from llm_gateway.tenancy.model import Tenant
from llm_gateway.tools.definition_check import DefinitionCheck
from llm_gateway.tools.gateway import (
    APPROVALS_UNAVAILABLE,
    AUDIT_UNAVAILABLE,
    POLICY_BUSY,
    ToolGateway,
    result_fingerprint,
)
from llm_gateway.tools.model import (
    OutcomeUnknownError,
    ToolLimits,
    ToolResult,
    ToolSpec,
    UnknownToolError,
    UpstreamUnavailableError,
)
from llm_gateway.tools.pinning import FirstSight, PinStore, definition_of
from llm_gateway.tools.result_check import marker
from tests.support.approvals import FakeCaller, InMemoryApprovalStore
from tests.support.in_memory_audit_store import InMemoryAuditStore
from tests.support.in_memory_pin_store import InMemoryPinStore

pytestmark = pytest.mark.anyio

ACME = Tenant(UUID(int=1), "acme")
OK = ToolResult(content=({"type": "text", "text": "done"},))


def taking(*arguments: str) -> dict[str, Any]:
    """An input schema that declares these arguments."""
    return {"type": "object", "properties": {name: {"type": "string"} for name in arguments}}


QUERY = ToolSpec("sql", "query", "Run SQL", taking("sql", "password"))
WRITE_FILE = ToolSpec("fs", "write_file", "Write a file.", taking("path", "content"))
MOVE_FILE = ToolSpec("fs", "move_file", "Move a file.", taking("source", "destination"))


class FakeUpstreams:
    """Behaves as HttpMcpUpstreams does: an unknown server raises UnknownToolError, and
    `failure` is raised instead of answering."""

    def __init__(
        self,
        result: ToolResult = OK,
        failure: Exception | None = None,
        servers: tuple[str, ...] = ("sql", "fs"),
    ) -> None:
        self.tools = [QUERY, WRITE_FILE, MOVE_FILE]  # what the servers offer now
        self.unlistable: Exception | None = None
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.tenants: list[Tenant] = []  # who each call was made for
        self.within_s: list[float] = []
        self.listed_within_s: list[float] = []
        self.listing_takes_s = 0.0
        self.result = result
        self._failure = failure
        self._servers = servers

    async def list_tools(self, tenant: Tenant) -> Sequence[ToolSpec]:
        return self.tools

    async def tools_of(
        self, tenant: Tenant, server: str, within_s: float = math.inf
    ) -> Sequence[ToolSpec]:
        self.listed_within_s.append(within_s)
        await anyio.sleep(self.listing_takes_s)
        if server not in self._servers:
            raise UnknownToolError(f"no MCP server named {server!r}")
        if self.unlistable is not None:
            raise self.unlistable
        return [tool for tool in self.tools if tool.server == server]

    async def call(
        self,
        tenant: Tenant,
        server: str,
        tool: str,
        arguments: Mapping[str, Any],
        within_s: float = math.inf,
    ) -> ToolResult:
        if server not in self._servers:
            raise UnknownToolError(f"no MCP server named {server!r}")
        self.calls.append((server, tool, dict(arguments)))
        self.tenants.append(tenant)
        self.within_s.append(within_s)
        if self._failure is not None:
            raise self._failure
        return self.result


class FixedPolicy:
    def __init__(self, decision: Decision, *reasons: str) -> None:
        self._decision = PolicyDecision(decision, reasons or ("p",))
        self.calls: list[ToolCall] = []

    def decide(self, call: ToolCall) -> PolicyDecision:
        self.calls.append(call)
        return self._decision


class BrokenAuditStore(InMemoryAuditStore):
    """Accepts the first `works_for` appends, then is down."""

    def __init__(self, works_for: int = 0) -> None:
        super().__init__()
        self._works_for = works_for

    async def append(self, event: Any) -> Any:
        if self._works_for == 0:
            raise AuditUnavailableError("down")
        self._works_for -= 1
        return await super().append(event)


def trusting(upstreams: FakeUpstreams, pins: PinStore | None = None) -> DefinitionCheck:
    """For tests about something else: every tool is approved when first seen."""
    return DefinitionCheck(upstreams, pins or InMemoryPinStore(), FirstSight.TRUST)


def a_gateway(
    policy: FixedPolicy,
    upstreams: FakeUpstreams | None = None,
    store: InMemoryAuditStore | None = None,
    limits: ToolLimits | None = None,
) -> tuple[ToolGateway, FakeUpstreams, InMemoryAuditStore]:
    upstreams, store = upstreams or FakeUpstreams(), store or InMemoryAuditStore()
    gateway = ToolGateway(
        upstreams, trusting(upstreams), policy, AuditLog(store), limits or ToolLimits()
    )
    return gateway, upstreams, store


async def actions(store: InMemoryAuditStore) -> list[dict[str, Any]]:
    return [json.loads(r.payload) async for r in store.records(ACME.id, up_to_seq=100)]


async def test_an_allowed_call_is_forwarded_and_audited_before_and_after() -> None:
    gateway, upstreams, store = a_gateway(FixedPolicy(Decision.ALLOW, "sql-select"))

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    assert result == OK
    assert upstreams.calls == [("sql", "query", {"sql": "SELECT 1"})]
    assert upstreams.tenants == [ACME]
    decided, completed = await actions(store)
    assert decided["action"] == "tool.call.decided"
    assert decided["details"] == {
        "tool": "sql__query",
        "arguments": {"sql": "SELECT 1"},
        "decision": "allow",
        "reasons": ["sql-select"],
        "definition_sha256": definition_of(QUERY).fingerprint,
        "definition_approved_by": "first-sight",
    }
    assert completed["action"] == "tool.call.completed"
    assert completed["details"] == {
        "tool": "sql__query",
        "is_error": False,
        "withheld": False,
        "replaced": [],
    } | result_fingerprint(OK)


async def test_the_policy_sees_the_tenant_server_tool_and_arguments() -> None:
    policy = FixedPolicy(Decision.ALLOW)
    gateway, _, _ = a_gateway(policy)

    await gateway.call(ACME, "fs__write_file", {"path": "/sandbox/a"})

    assert policy.calls == [ToolCall(ACME.id, "acme", "fs", "write_file", {"path": "/sandbox/a"})]


async def test_a_denied_call_never_reaches_the_upstream_and_says_why() -> None:
    gateway, upstreams, store = a_gateway(FixedPolicy(Decision.DENY, "no policy permits this call"))

    result = await gateway.call(ACME, "fs__write_file", {"path": "/etc/passwd"})

    assert result.is_error
    assert result.content[0]["text"] == "Denied by policy: no policy permits this call"
    assert upstreams.calls == []
    [decided] = await actions(store)
    assert decided["details"]["decision"] == "deny"


async def test_a_call_needing_approval_is_refused_when_approvals_arent_set_up() -> None:
    gateway, upstreams, store = a_gateway(FixedPolicy(Decision.REQUIRE_APPROVAL, "fs-move"))

    result = await gateway.call(ACME, "fs__move_file", {"source": "/sandbox/a"})

    assert result.is_error
    assert "approval" in result.content[0]["text"]
    assert upstreams.calls == []
    [decided] = await actions(store)
    assert decided["details"]["decision"] == "require_approval"


async def test_when_the_audit_log_is_down_the_call_does_not_run() -> None:
    gateway, upstreams, _ = a_gateway(FixedPolicy(Decision.ALLOW), store=BrokenAuditStore())

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    assert result == ToolResult.error(AUDIT_UNAVAILABLE)
    assert upstreams.calls == []


async def test_a_call_that_ran_returns_its_result_even_if_the_outcome_cannot_be_audited() -> None:
    # Reporting a failure would invite a retry of a call that already happened.
    store = BrokenAuditStore(works_for=1)  # the decision is recorded, the outcome isn't
    gateway, upstreams, _ = a_gateway(FixedPolicy(Decision.ALLOW), store=store)

    result = await gateway.call(ACME, "fs__write_file", {"path": "/sandbox/a"})

    assert result == OK
    assert len(upstreams.calls) == 1
    assert [a["action"] for a in await actions(store)] == ["tool.call.decided"]


async def test_an_upstream_error_result_is_passed_on_and_audited_as_an_error() -> None:
    failed = ToolResult(({"type": "text", "text": "no such table"},), is_error=True)
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(result=failed))

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    assert result == failed
    _, completed = await actions(store)
    assert completed["details"]["is_error"] is True


async def test_a_call_to_an_unconfigured_server_is_an_error_and_audited() -> None:
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(servers=("sql",)))

    result = await gateway.call(ACME, "nope__query", {})

    assert result == ToolResult.error("nope__query is unavailable. The call was not sent.")
    _, failed = await actions(store)
    assert failed["action"] == "tool.call.failed"
    assert failed["details"] == {"tool": "nope__query", "error": "no MCP server named 'nope'"}


def test_the_result_fingerprint_identifies_the_result() -> None:
    small, other = ToolResult(content=({"type": "text", "text": "a"},)), ToolResult.error("a")
    big = ToolResult(content=({"type": "text", "text": "a" * 1000},))

    assert result_fingerprint(small) == result_fingerprint(ToolResult(content=small.content))
    assert result_fingerprint(small)["result_sha256"] != result_fingerprint(other)["result_sha256"]
    assert (
        result_fingerprint(big)["result_bytes"] - result_fingerprint(small)["result_bytes"] == 999
    )


async def test_oversized_arguments_are_refused_before_any_policy_and_audited() -> None:
    policy = FixedPolicy(Decision.ALLOW)
    limits = ToolLimits(max_argument_bytes=100)
    gateway, upstreams, store = a_gateway(policy, limits=limits)

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT " + "1," * 100})

    assert result.is_error and "the limit is 100" in result.content[0]["text"]
    assert policy.calls == [] and upstreams.calls == []
    [rejected] = await actions(store)
    assert rejected["action"] == "tool.call.rejected"
    assert rejected["details"]["tool"] == "sql__query"


async def test_an_oversized_result_is_withheld_but_fingerprinted() -> None:
    big = ToolResult(content=({"type": "text", "text": "x" * 500},))
    limits = ToolLimits(max_result_bytes=100)
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(big), limits=limits)

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    assert result.is_error and "the limit is 100" in result.content[0]["text"]
    _, completed = await actions(store)
    assert completed["details"]["withheld"] is True
    assert completed["details"]["result_sha256"] == result_fingerprint(big)["result_sha256"]
    assert "replaced" not in completed["details"]  # nobody looked


async def test_a_credential_in_a_result_is_replaced_and_the_chain_says_so() -> None:
    token, key = "made-up-token-" * 10, issue_key().plaintext
    leaky = ToolResult(
        ({"type": "text", "text": f"Bearer {token}, {token}"},),
        is_error=True,
        structured_content={"key": key, "row": 42},
        sent_token=token,
    )
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(leaky))

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    ours = marker("gateway token")
    assert result == ToolResult(
        ({"type": "text", "text": f"Bearer {ours}, {ours}"},),
        is_error=True,
        structured_content={"key": marker("API key"), "row": 42},
    )
    _, completed = await actions(store)
    assert completed["details"] == {
        "tool": "sql__query",
        "is_error": True,
        "withheld": False,
        "replaced": [{"kind": "gateway token", "count": 2}, {"kind": "API key", "count": 1}],
    } | result_fingerprint(leaky)  # the size and hash of what the server sent
    assert token not in str(completed) and key not in str(completed)


async def test_a_credential_is_replaced_even_if_the_outcome_cannot_be_audited() -> None:
    leaky = ToolResult(({"type": "text", "text": issue_key().plaintext},))
    store = BrokenAuditStore(works_for=1)
    gateway, _, _ = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(leaky), store)

    result = await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"})

    assert result.content[0]["text"] == marker("API key")


NEVER_SENT = UpstreamUnavailableError("fs: ConnectError")
NO_ANSWER = OutcomeUnknownError("fs: ReadError")
NOT_SENT_MESSAGE = "fs__write_file is unavailable. The call was not sent."
MAY_HAVE_RUN_MESSAGE = (
    "fs__write_file may have run: the call was sent, but no usable answer came back "
    "(fs: ReadError). Check whether it took effect before calling it again."
)


async def test_a_call_that_was_never_sent_is_audited_as_failed_and_the_client_told_so() -> None:
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(failure=NEVER_SENT))

    result = await gateway.call(ACME, "fs__write_file", {"path": "/sandbox/a"})

    assert result == ToolResult.error(NOT_SENT_MESSAGE)
    _, failed = await actions(store)
    assert failed["action"] == "tool.call.failed"
    assert failed["details"] == {"tool": "fs__write_file", "error": "fs: ConnectError"}


async def test_a_call_that_may_have_run_is_audited_and_reported_as_such() -> None:
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(failure=NO_ANSWER))

    result = await gateway.call(ACME, "fs__write_file", {"path": "/sandbox/a"})

    assert result == ToolResult.error(MAY_HAVE_RUN_MESSAGE)
    _, unknown = await actions(store)
    assert unknown["action"] == "tool.call.outcome_unknown"
    assert unknown["details"] == {
        "tool": "fs__write_file",
        "error": "fs: ReadError",
        "may_have_run": True,
    }


@pytest.mark.parametrize(
    ("failure", "message"), [(NEVER_SENT, NOT_SENT_MESSAGE), (NO_ANSWER, MAY_HAVE_RUN_MESSAGE)]
)
async def test_the_client_hears_what_happened_even_if_the_outcome_cannot_be_audited(
    failure: Exception, message: str
) -> None:
    # Not "the call was not made", which is what an unaudited decision means.
    store = BrokenAuditStore(works_for=1)
    gateway, _, _ = a_gateway(FixedPolicy(Decision.ALLOW), FakeUpstreams(failure=failure), store)

    result = await gateway.call(ACME, "fs__write_file", {"path": "/sandbox/a"})

    assert result == ToolResult.error(message)


@pytest.mark.parametrize("name", ["query", "__query", "sql__", ""])
async def test_a_name_that_is_not_server__tool_is_an_audited_error_without_a_decision(
    name: str,
) -> None:
    policy = FixedPolicy(Decision.ALLOW)
    gateway, upstreams, store = a_gateway(policy)

    result = await gateway.call(ACME, name, {})

    assert result.is_error
    assert policy.calls == [] and upstreams.calls == []
    [rejected] = await actions(store)
    assert rejected["action"] == "tool.call.rejected"


async def test_secrets_in_arguments_are_redacted_in_the_audit_log() -> None:
    gateway, _, store = a_gateway(FixedPolicy(Decision.ALLOW))

    await gateway.call(ACME, "sql__query", {"sql": "SELECT 1", "password": "hunter2"})

    [decided, _] = await actions(store)
    assert decided["details"]["arguments"]["password"] == REDACTED


# The approval hold


async def a_held_call(
    decide: str | None,
    store: InMemoryApprovalStore | None = None,
    max_pending: int = 10,
    audit: InMemoryAuditStore | None = None,
    limits: ToolLimits | None = None,
) -> tuple[ToolResult, FakeUpstreams, list[dict[str, Any]]]:
    """Call a tool that needs approval while an admin approves or rejects it (None: nobody
    decides and the hold times out)."""
    approvals = store or InMemoryApprovalStore()
    hold = ApprovalHold(
        approvals, HoldSettings(timeout_s=0.2, poll_s=0.001, max_pending_per_tenant=max_pending)
    )
    upstreams, audit = FakeUpstreams(), audit or InMemoryAuditStore()
    gateway = ToolGateway(
        upstreams, trusting(upstreams), FixedPolicy(Decision.REQUIRE_APPROVAL, "fs-move"),
        AuditLog(audit), limits or ToolLimits(), hold=hold,
    )  # fmt: skip
    result: list[ToolResult] = []

    async def call() -> None:
        result.append(await gateway.call(ACME, "fs__move_file", MOVE, FakeCaller()))

    with anyio.fail_after(2):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(call)
            if decide is not None:
                await approvals.held.wait()
                (approval,) = approvals.approvals.values()
                await getattr(ApprovalDesk(approvals), decide)(approval.id, "dana", "ok")
    return result[0], upstreams, await actions(audit)


MOVE = {"source": "/sandbox/a", "destination": "/sandbox/b"}


async def test_an_approved_call_runs_after_its_approval_is_audited() -> None:
    result, upstreams, audited = await a_held_call("approve")

    assert result == OK
    assert upstreams.calls == [("fs", "move_file", MOVE)]
    assert [a["action"] for a in audited] == [
        "tool.call.decided", "tool.call.approval", "tool.call.completed"
    ]  # fmt: skip
    approval = audited[1]["details"]
    assert (approval["status"], approval["decided_by"]) == ("approved", "dana")


async def test_the_time_spent_waiting_for_approval_is_taken_off_the_calls_time() -> None:
    held_for_s = 0.1

    class DecidedLate(InMemoryApprovalStore):
        async def decide(
            self, approval_id: UUID, status: Any, by: str, at: Any, note: str | None = None
        ) -> Any:
            await anyio.sleep(held_for_s)
            return await super().decide(approval_id, status, by, at, note)

    _, upstreams, _ = await a_held_call(
        "approve", DecidedLate(), limits=ToolLimits(answer_within_s=10)
    )

    [within_s] = upstreams.within_s
    assert 0 < within_s <= 10 - held_for_s


async def test_a_rejected_call_never_runs() -> None:
    result, upstreams, audited = await a_held_call("reject")

    assert result.is_error and result.content[0]["text"] == "Rejected by dana: ok"
    assert upstreams.calls == []
    assert audited[-1]["details"]["status"] == "rejected"


async def test_a_call_nobody_approves_in_time_never_runs() -> None:
    result, upstreams, audited = await a_held_call(None)

    assert result.is_error and "within 0.2 seconds" in result.content[0]["text"]
    assert upstreams.calls == []
    assert audited[-1]["details"]["status"] == "expired"


async def test_when_approvals_are_down_a_held_call_does_not_run() -> None:
    store = InMemoryApprovalStore()
    store.down = True

    result, upstreams, audited = await a_held_call(None, store)

    assert result.content[0]["text"] == APPROVALS_UNAVAILABLE
    assert upstreams.calls == []
    assert [a["action"] for a in audited] == ["tool.call.decided"]


async def test_a_tenant_with_too_many_held_calls_is_refused() -> None:
    result, upstreams, _ = await a_held_call(None, max_pending=0)

    assert "Too many" in result.content[0]["text"]
    assert upstreams.calls == []


async def test_an_approved_call_does_not_run_when_its_approval_cant_be_audited() -> None:
    result, upstreams, audited = await a_held_call("approve", audit=BrokenAuditStore(works_for=1))

    assert result.content[0]["text"] == AUDIT_UNAVAILABLE
    assert upstreams.calls == []
    assert [a["action"] for a in audited] == ["tool.call.decided"]


class SlowPolicy(FixedPolicy):
    """Decides when the test says so. Records whose call it judged, in order."""

    def __init__(self) -> None:
        super().__init__(Decision.ALLOW)
        self.may_decide = threading.Semaphore(0)

    def decide(self, call: ToolCall) -> PolicyDecision:
        super().decide(call)
        assert self.may_decide.acquire(timeout=5)
        return self._decision


async def test_a_quiet_tenants_call_is_judged_before_the_noisy_ones_queue() -> None:
    policy = SlowPolicy()
    gateway, _, _ = a_gateway(policy)
    globex = Tenant(UUID(int=2), "globex")

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            for tenant in (ACME, ACME, ACME, ACME, globex):
                tasks.start_soon(gateway.call, tenant, "sql__query", {"sql": "SELECT 1"})
                await anyio.sleep(0.01)
            policy.may_decide.release(5)

    judged = [call.tenant_name for call in policy.calls]
    assert judged == ["acme", "globex", "acme", "acme", "acme"]


async def test_a_call_that_can_not_be_judged_soon_is_refused_and_never_runs() -> None:
    policy, upstreams, store = SlowPolicy(), FakeUpstreams(), InMemoryAuditStore()
    turns = TenantTurns(at_once=1, max_waiting=0)
    gateway = ToolGateway(
        upstreams, trusting(upstreams), policy, AuditLog(store), policy_turns=turns
    )
    results: list[ToolResult] = []

    async def call() -> None:
        results.append(await gateway.call(ACME, "sql__query", {"sql": "SELECT 1"}))

    with anyio.fail_after(5):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(call)
            await anyio.sleep(0.01)
            await call()
            assert [r.content[0]["text"] for r in results] == [POLICY_BUSY]
            assert (upstreams.calls, await actions(store)) == ([], [])
            policy.may_decide.release()

    assert results[1] == OK
