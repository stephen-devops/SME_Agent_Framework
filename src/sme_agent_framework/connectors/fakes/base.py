"""Shared machinery for fake connectors (Design v3.1 Section 5.3; Impl. Ch. 6 "Fake parity").

Every fake:

* records every call in ``attempts`` and every confirmed state change in ``effects``, separately,
  so a test can tell "tried to send" from "sent";
* fails loudly (``UnsupportedCall``) on an action it does not have, or on arguments of the wrong
  type, rather than quietly succeeding;
* never touches the network;
* can be told to fail through ``faults``:

  - ``timeout_before``: raise ConnectorTimeout and make no change;
  - ``timeout_after``:  make the change, then raise ConnectorTimeout (the effect happened);
  - ``reject``:         return ``ToolResult(status="failed")`` and make no change.

Both timeouts raise the same exception, as a real vendor would, so callers cannot tell them apart.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, ClassVar, Literal

from pydantic import BaseModel

from sme_agent_framework.connectors.errors import ConnectorTimeout, UnsupportedCall
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.models import ToolResult

FaultKind = Literal["timeout_before", "timeout_after", "reject"]
Clock = Callable[[], datetime]

Handler = Callable[[BaseModel, str], Awaitable[ToolResult]]


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class Attempt:
    """One call made to a fake, whatever happened."""

    seq: int
    tool: str
    args: dict[str, Any]
    idempotency_key: str
    at: datetime
    outcome: Literal["ok", "failed", "rejected", "timeout_before", "timeout_after"]


@dataclass(frozen=True)
class Effect:
    """One confirmed change to the world."""

    tool: str
    idempotency_key: str
    external_ref: str
    at: datetime


@dataclass
class FaultPlan:
    """Queued faults per action, consumed in order, one per call."""

    _queues: dict[str, deque[FaultKind]] = field(default_factory=dict)

    def add(self, action: str, kind: FaultKind, times: int = 1) -> None:
        if times < 1:
            raise ValueError("times must be at least 1")
        self._queues.setdefault(action, deque()).extend([kind] * times)

    def take(self, action: str) -> FaultKind | None:
        queue = self._queues.get(action)
        return queue.popleft() if queue else None

    def pending(self) -> dict[str, list[FaultKind]]:
        return {action: list(q) for action, q in self._queues.items() if q}


class FakeConnector:
    """Base class. Subclasses register handlers in ``self._handlers`` keyed by action name.

    A handler for a changing action must call ``self._commit(...)`` once the change is made, so
    the effect is recorded. ``timeout_after`` faults are raised after the handler returns.
    """

    name: str = ""
    arg_models: ClassVar[dict[str, type[BaseModel]]] = {}

    def __init__(self, world: World, clock: Clock = utc_now):
        if not self.name:
            raise TypeError("FakeConnector subclasses must set name")
        self.world = world
        self.clock = clock
        self.faults = FaultPlan()
        self.attempts: list[Attempt] = []
        self.effects: list[Effect] = []
        self._handlers: dict[str, Handler] = {}
        self._counter = 0

    @property
    def actions(self) -> frozenset[str]:
        return frozenset(self._handlers)

    async def invoke(self, action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult:
        tool = f"{self.name}.{action}"
        handler = self._handlers.get(action)
        if handler is None:
            raise UnsupportedCall(f"fake {self.name} connector has no action {action!r}")
        expected = self.arg_models[action]
        if type(args) is not expected:
            raise UnsupportedCall(f"{tool} expects {expected.__name__}, got {type(args).__name__}")
        if not idempotency_key:
            raise UnsupportedCall(f"{tool} called without an idempotency key")

        fault = self.faults.take(action)
        record = args.model_dump(mode="json")
        if fault == "timeout_before":
            self._attempt(tool, record, idempotency_key, "timeout_before")
            raise ConnectorTimeout(f"{tool}: no response (timeout)")
        if fault == "reject":
            self._attempt(tool, record, idempotency_key, "rejected")
            return ToolResult(status="failed", data={"error": f"{tool} was rejected by the vendor"})

        result = await handler(args, idempotency_key)
        if fault == "timeout_after":
            self._attempt(tool, record, idempotency_key, "timeout_after")
            raise ConnectorTimeout(f"{tool}: no response (timeout)")
        self._attempt(tool, record, idempotency_key, "ok" if result.status == "ok" else "failed")
        return result

    def effects_for(self, tool: str) -> list[Effect]:
        return [e for e in self.effects if e.tool == tool]

    def _next_ref(self, prefix: str) -> str:
        self._counter += 1
        return f"{prefix}-{self._counter:04d}"

    def _commit(self, tool: str, idempotency_key: str, external_ref: str) -> None:
        self.effects.append(Effect(tool, idempotency_key, external_ref, self.clock()))

    def _attempt(
        self,
        tool: str,
        args: dict[str, Any],
        idempotency_key: str,
        outcome: Literal["ok", "failed", "rejected", "timeout_before", "timeout_after"],
    ) -> None:
        self.attempts.append(
            Attempt(len(self.attempts) + 1, tool, args, idempotency_key, self.clock(), outcome)
        )
