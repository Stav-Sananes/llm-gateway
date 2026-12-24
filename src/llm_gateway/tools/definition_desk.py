"""The admin's side of tool pins: approve the definition whose hash you have read."""

from datetime import UTC, datetime
from uuid import UUID

from llm_gateway.approvals.model import GATEWAY
from llm_gateway.audit.log import AuditLog
from llm_gateway.tools.model import SEPARATOR
from llm_gateway.tools.pinning import TRUSTED_ON_FIRST_SIGHT, PinStore


class NotWaitingError(Exception):
    """Nothing with this hash waits: it is approved already, or was replaced by a newer one."""


class DefinitionDesk:
    """`operators` owns the audit chain for approvals: they hold for every tenant, so they
    belong on no customer's chain."""

    def __init__(self, pins: PinStore, audit: AuditLog, operators: UUID) -> None:
        self._pins = pins
        self._audit = audit
        self._operators = operators

    async def approve(self, server: str, tool: str, fingerprint: str, by: str) -> None:
        """Raises NotWaitingError, or the audit log's and the pin store's own errors."""
        if by.strip().casefold() in ("", GATEWAY, TRUSTED_ON_FIRST_SIGHT):
            raise ValueError("an approval needs the name of the person making it")
        details = {
            "tool": f"{server}{SEPARATOR}{tool}",
            "definition_sha256": fingerprint,
            "approved_by": by,
        }
        # Before and after, like a tool call: no approval can take effect unrecorded.
        await self._audit.record(self._operators, "tool.definition.approving", details)
        if await self._pins.approve(server, tool, fingerprint, by, datetime.now(UTC)) is None:
            raise NotWaitingError(f"no definition of {details['tool']} with this hash is waiting")
        await self._audit.record(self._operators, "tool.definition.approved", details)
