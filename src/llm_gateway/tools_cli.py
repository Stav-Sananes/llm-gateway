"""`llm-gateway tools …`: what an admin types to read and approve tool definitions.

Whatever a server wrote is printed as ASCII JSON text: control characters, line breaks and
look-alike letters show up as \\u escapes, so they can't forge or hide a line.
"""

import argparse
import asyncio
import difflib
import json
import shlex
import sys

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from llm_gateway.approvals_cli import login
from llm_gateway.audit.log import AuditLog
from llm_gateway.audit.ports import AuditUnavailableError
from llm_gateway.config import Settings
from llm_gateway.main import build_engine
from llm_gateway.storage.audit_store import PostgresAuditStore
from llm_gateway.storage.pin_store import PostgresPinStore
from llm_gateway.storage.tenant_store import PostgresTenantStore
from llm_gateway.tenancy.admin import operators_of
from llm_gateway.tools.definition_desk import DefinitionDesk, NotWaitingError
from llm_gateway.tools.model import SEPARATOR
from llm_gateway.tools.pinning import PinsUnavailableError, ToolDefinition, ToolPin

_LINE_CHARS = 100
_CONTINUED = "    ... "  # starts each folded line, so that no server text starts one


def add_commands(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    tools = commands.add_parser("tools", help="review the tool definitions of MCP servers")
    actions = tools.add_subparsers(dest="action", required=True)
    actions.add_parser(
        "list",
        help="new and changed tools that wait for review, oldest first. A tool that breaks the "
        "rules for names and texts can't be approved and isn't here: see the gateway's log",
    )
    diff = actions.add_parser("diff", help="the approved definition against the one that waits")
    diff.add_argument("tool", help="as `list` shows it")
    approve = actions.add_parser("approve", help="let clients use the definition you have read")
    approve.add_argument("tool", help="as `list` shows it")
    approve.add_argument("hash", help="the full hash that `diff` printed")
    approve.add_argument("--by", default=None, help="who approves (default: your login)")


def run(args: argparse.Namespace, settings: Settings) -> int:
    return asyncio.run(_run(args, settings))


async def _run(args: argparse.Namespace, settings: Settings) -> int:
    engine = build_engine(settings)
    pins = PostgresPinStore(engine)
    try:
        waiting = {_shown_name(pin): pin for pin in await pins.awaiting_approval()}
        if args.action == "list":
            for name, pin in waiting.items():
                print(_summary(name, pin))
        elif args.tool not in waiting:
            raise NotWaitingError(f"no definition of {args.tool!r} is waiting")
        elif args.action == "diff":
            print(_difference(args.tool, waiting[args.tool]))
        else:
            by = args.by if args.by is not None else login()
            await _approve(engine, waiting[args.tool], args.hash, by)
            print(f"approved {args.tool} {args.hash} by {by}")
    except (NotWaitingError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except (
        AuditUnavailableError, PinsUnavailableError, SQLAlchemyError, OSError, TimeoutError
    ):  # fmt: skip
        print("error: database unavailable", file=sys.stderr)
        return 1
    finally:
        await engine.dispose()
    return 0


async def _approve(engine: AsyncEngine, pin: ToolPin, fingerprint: str, by: str) -> None:
    operators = await operators_of(PostgresTenantStore(engine))
    desk = DefinitionDesk(
        PostgresPinStore(engine), AuditLog(PostgresAuditStore(engine)), operators.id
    )
    await desk.approve(pin.server, pin.tool, fingerprint, by)


def _shown_name(pin: ToolPin) -> str:
    return _ascii(f"{pin.server}{SEPARATOR}{pin.tool}")


def _summary(name: str, pin: ToolPin) -> str:
    assert pin.pending is not None and pin.pending_seen_at is not None  # noqa: S101 - it waits
    state = "new" if pin.approved is None else "changed"
    return (
        f"{name}  {state}  seen {pin.pending_seen_at:%Y-%m-%d %H:%M} UTC  {pin.pending.fingerprint}"
    )


def _difference(name: str, pin: ToolPin) -> str:
    assert pin.pending is not None  # noqa: S101 - it waits
    approved_by = f"approved by {_ascii(pin.approved_by)}" if pin.approved_by else "never approved"
    changes = difflib.unified_diff(
        _lines(pin.approved), _lines(pin.pending), approved_by, "waiting", n=1000, lineterm=""
    )
    shown = [part for line in changes for part in _folded(line)]
    # People paste this into a shell, and the server chose the tool's name.
    command = shlex.join(["llm-gateway", "tools", "approve", name, pin.pending.fingerprint])
    return "\n".join([*shown, "", "To approve exactly this definition:", command])


def _ascii(text: str) -> str:
    return json.dumps(text)[1:-1]


def _lines(definition: ToolDefinition | None) -> list[str]:
    if definition is None:
        return []
    return json.dumps(json.loads(definition.canonical), indent=2, sort_keys=True).splitlines()


def _folded(line: str) -> list[str]:
    """Folded here, because a terminal would start a wrapped line with the server's text."""
    first, rest = line[:_LINE_CHARS], line[_LINE_CHARS:]
    pieces = [rest[i : i + _LINE_CHARS] for i in range(0, len(rest), _LINE_CHARS)]
    return [first, *(f"{line[0]}{_CONTINUED}{piece}" for piece in pieces)]
