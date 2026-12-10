"""Framework protocols (Impl. Ch. 4; Design v3.1 Section 2.13).

Gate, ToolExecutor and Runner come from Impl. Ch. 4. Connector and Reconcilable were added in T3
(the Tool interface is ``ToolSpec`` in ``connectors.catalogue``); FactsProvider and AuditSink in
T4. The Rule interface lives with the gate in ``gate.rules`` because it needs ``ToolSpec``.
ApprovalChannel and EventSource are Phase 2.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from pydantic import BaseModel

from sme_agent_framework.core.configuration import Configuration
from sme_agent_framework.core.models import (
    AuditEntry,
    GateDecision,
    InvoiceFacts,
    ProposedAction,
    ToolResult,
)

ConfigSource = Callable[[str], Configuration | None]
"""Returns the current validated configuration for an agent ID, or None if there is none.

The gate and the executor both call it on every action, so a change (``enabled: false``, a new
policy version, a tool removed from the allowlist) takes effect at once.
"""

Clock = Callable[[], datetime]
"""Returns the current time, timezone-aware. Injected so tests control time."""


class Connector(Protocol):
    """Reaches one piece of client software and performs its narrow actions.

    Only the executor calls ``invoke``. ``args`` is the tool's validated argument model.
    ``idempotency_key`` is the action ID; connectors pass it to the vendor where the vendor
    supports one. Raises ``ConnectorTimeout`` when the outcome is uncertain and
    ``UnsupportedCall`` for an action it does not have.
    """

    name: str

    async def invoke(self, action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult: ...


class Gate(Protocol):
    """Judges one proposal: allow (with a permit), deny or ask. Never calls a connector."""

    async def evaluate(self, p: ProposedAction) -> GateDecision: ...


class ToolExecutor(Protocol):
    """Verifies the permit against the actual proposal and runs it at most once.

    The only component that reaches connectors.
    """

    async def execute(self, p: ProposedAction, permit_id: str) -> ToolResult: ...


class Runner(Protocol):
    """Starts and resumes runs for a thread. Returns a run reference, not a final answer."""

    async def start(self, event_id: str) -> str: ...

    async def resume(self, approval_event_id: str) -> str: ...


class Reconcilable(Protocol):
    """A connector that can look up whether an action already took effect (Impl. Ch. 8, 14).

    Used after an uncertain outcome instead of blindly retrying. Returns the recorded result for
    the effect made with ``idempotency_key``, or None if there is none.
    """

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None: ...


class FactsProvider(Protocol):
    """Read-only business facts for rules and stale-fact checks (D10; Design v3.1 Section 2.6).

    The gate reads facts only through this port, never from the LLM's account of them, and never
    through a connector. Implementations must not change anything.
    """

    async def is_known_contact(self, email: str) -> bool: ...

    async def invoice(self, invoice_id: str) -> InvoiceFacts | None: ...


class AuditSink(Protocol):
    """Append-only audit log (D11; Impl. Ch. 15).

    ``append`` must raise if the entry cannot be recorded; callers then refuse to act.
    """

    async def append(self, entry: AuditEntry) -> None: ...
