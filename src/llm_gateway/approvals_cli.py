"""`llm-gateway approvals …`: what an admin types to see and decide held tool calls."""

import argparse
import asyncio
import getpass
import json
import shutil
import sys
from collections.abc import Iterator
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError

from llm_gateway.approvals.desk import ApprovalDesk, ApprovalNotFoundError, ApprovalNotPendingError
from llm_gateway.approvals.hold import utc_now
from llm_gateway.approvals.model import Approval
from llm_gateway.approvals.ports import ApprovalUnavailableError
from llm_gateway.config import Settings
from llm_gateway.main import build_engine
from llm_gateway.policy.facts import (
    UnsafeArgumentError,
    derive_facts,
    judged_paths,
    unjudged_arguments,
)
from llm_gateway.storage.approval_store import PostgresApprovalStore

_SHOWN_ARGUMENT_CHARS = 120

# What the policy judged comes last, and stays short whatever the client sent.
_SHOWN_PATHS = 10
_FACT_HEAD_CHARS, _FACT_TAIL_CHARS = 120, 60
# Only the gateway's own rows start with "|": the call's rows start with a space or a brace.
_FACT, _FACT_CONTINUED, _CALL_CONTINUED = "| ", "|     ", "    ... "
_MIN_ROW_CHARS, _MAX_ROW_CHARS = 40, 100  # a terminal outside this counts as the nearest


def add_commands(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    approvals = commands.add_parser("approvals", help="see and decide tool calls held for approval")
    actions = approvals.add_subparsers(dest="action", required=True)
    actions.add_parser("list", help="what is waiting, oldest first")
    actions.add_parser("show", help="one approval, arguments in full").add_argument("id", type=UUID)
    for name in ("approve", "reject"):
        decide = actions.add_parser(name, help=f"{name} a waiting call")
        decide.add_argument("id", type=UUID)
        decide.add_argument("--note", help="why; the client sees it on a rejection")
        decide.add_argument("--by", default=None, help="who decides (default: your login)")
        decide.add_argument(
            "--yes", action="store_true", help="don't show the call and ask first (scripts)"
        )


def run(args: argparse.Namespace, settings: Settings) -> int:
    return asyncio.run(_run(args, settings))


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = build_engine(settings)
    desk = ApprovalDesk(PostgresApprovalStore(engine))
    try:
        if args.action == "list":
            for approval in await desk.waiting():
                print(_summary(approval))
        elif args.action == "show":
            print(_details(await desk.show(args.id)))
        else:
            by = args.by if args.by is not None else login()
            if not args.yes and not _confirmed(await desk.show(args.id), args.action):
                print("nothing decided")
                return 1
            decide = desk.approve if args.action == "approve" else desk.reject
            decided = await decide(args.id, by, args.note)
            print(f"{decided.status} {decided.id} ({_printable(decided.tool)}) by {by}")
    except (ApprovalNotFoundError, ApprovalNotPendingError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except (ApprovalUnavailableError, SQLAlchemyError, OSError, TimeoutError):
        print("error: database unavailable", file=sys.stderr)
        return 1
    finally:
        await engine.dispose()
    return 0


def login() -> str:
    try:
        return getpass.getuser()
    except (KeyError, OSError) as error:  # no passwd entry, as in many containers
        raise ValueError("can't tell who you are; pass --by NAME") from error


def _confirmed(approval: Approval, action: str) -> bool:
    """Show exactly what would run, then ask: the list's one-line summary can be cut off."""
    print(_details(approval))
    return input(f"{action} this call? [y/N] ").strip().lower() == "y"


def _printable(text: str) -> str:
    """Client-controlled text, safe to put on an admin's terminal: no control characters
    (newlines, ANSI escapes) that could forge or hide a line."""
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in text)


def _summary(approval: Approval) -> str:
    left = (approval.expires_at - utc_now()).total_seconds()
    arguments = json.dumps(approval.arguments, sort_keys=True)
    if len(arguments) > _SHOWN_ARGUMENT_CHARS:
        arguments = arguments[:_SHOWN_ARGUMENT_CHARS] + "… (see `approvals show`)"
    return (
        f"{approval.id}  {_printable(approval.tenant_name)}  {_printable(approval.tool)}  "
        f"expires in {left:.0f}s  {arguments}"
    )


def _details(approval: Approval) -> str:
    """The whole call, then what the policy judged: next to the question, so that nothing in the
    call can push it off the screen."""
    call = [row for line in _call(approval).splitlines() for row in _folded(line, _CALL_CONTINUED)]
    facts = [row for fact in _judged(approval) for row in _folded(_FACT + fact, _FACT_CONTINUED)]
    return "\n".join([*call, "", "What the policy judged:", *facts])


def _judged(approval: Approval) -> Iterator[str]:
    """Derived again from the stored arguments, by the code that the policy engine uses."""
    shown = {"tool": approval.tool, "tenant": approval.tenant_name}
    try:
        facts = derive_facts(approval.arguments)
        paths = judged_paths(approval.arguments)
    except UnsafeArgumentError as error:  # held by a gateway with other rules than ours
        facts, paths = {"can't be judged": str(error)}, []
    facts.pop("paths", None)  # `paths` has these, and the listed ones too
    sql = {f"sql.{name}": value for name, value in facts.pop("sql", {}).items()}
    unjudged = unjudged_arguments(approval.arguments)
    not_checked = {"not checked as a path or as SQL": unjudged} if unjudged else {}
    named = [*(shown | sql | not_checked | facts).items(), *paths[:_SHOWN_PATHS]]
    texts = [(name, json.dumps(value)) for name, value in named]
    yield from (f"{name}: {_shortened(text)}" for name, text in texts)
    if len(paths) > _SHOWN_PATHS or any(_shortened(text) != text for _, text in texts):
        yield "INCOMPLETE: not everything fits here. Read the whole call above."


def _shortened(text: str) -> str:
    cut = len(text) - _FACT_HEAD_CHARS - _FACT_TAIL_CHARS
    if cut <= 0:
        return text
    return f"{text[:_FACT_HEAD_CHARS]} [... {cut} characters ...] {text[-_FACT_TAIL_CHARS:]}"


def _folded(line: str, continued: str) -> Iterator[str]:
    """Folded here, because a terminal would start a wrapped row with the client's text."""
    width = min(max(shutil.get_terminal_size().columns, _MIN_ROW_CHARS), _MAX_ROW_CHARS)
    yield line[:width]
    step = width - len(continued)
    for start in range(width, len(line), step):
        yield continued + line[start : start + step]


def _call(approval: Approval) -> str:
    return json.dumps(
        {
            "id": str(approval.id),
            "tenant": approval.tenant_name,
            "tool": approval.tool,
            "arguments": approval.arguments,
            "reasons": list(approval.reasons),
            "status": approval.status.value,
            "requested_at": approval.requested_at.isoformat(),
            "expires_at": approval.expires_at.isoformat(),
            "decided_by": approval.decided_by,
            "note": approval.note,
        },
        indent=2,
        sort_keys=True,
    )
