"""ThreadStateStore: framework-owned checkpoints (Impl. Ch. 13; D17; T7).

One checkpoint per thread holds what the next segment needs: the serialised conversation, the
calls awaiting approval (with their action IDs, so an approval binds to exactly that action),
cumulative usage for the running limits, and status. Saves are compare-and-swap on ``revision``.

The conversation is stored as the JSON bytes from Pydantic AI's ``ModelMessagesTypeAdapter`` and
loaded back through it on resume, so every resume exercises the adapter round trip.

Two implementations share the ``CheckpointStore`` interface: in memory for the harness (D17), and
``PostgresThreadStateStore`` / ``PostgresWorkflowStateStore`` (``persistence.postgres_state``).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal, Protocol

ThreadStatus = Literal[
    "running",
    "awaiting_approval",
    "completed",
    "limit_reached",  # a limit ended the run; treated as a request to the owner (D12)
    "stopped",  # the agent is disabled or not configured; nothing was run
    "failed",
]


@dataclass(frozen=True)
class PendingCall:
    """A tool call deferred for approval, as the gate judged it."""

    call_id: str
    action_id: str
    tool: str  # canonical name
    args: dict[str, Any]  # canonical, validated
    digest: str
    reason: str
    rule_ids: tuple[str, ...]


@dataclass(frozen=True)
class ThreadCheckpoint:
    thread_id: str
    client_id: str
    agent_id: str
    actor_id: str
    status: ThreadStatus
    segments: int  # run segments started on this thread
    run_id: str  # the latest segment
    policy_version: str
    messages_json: bytes = b"[]"
    pending: tuple[PendingCall, ...] = ()
    usage_json: bytes = b"{}"
    spend_eur: Decimal = Decimal(0)
    output: str | None = None
    error: str | None = None
    updated_at: datetime | None = None
    revision: int = 0
    history: tuple[str, ...] = field(default=())  # run IDs of earlier segments


@dataclass(frozen=True)
class StepRecord:
    """One action a fixed workflow proposed, and what became of it."""

    step: str
    action_id: str
    tool: str
    args: dict[str, Any]
    verdict: str  # the gate's verdict, or "declined" by the owner
    result: dict[str, Any]  # the ToolResult (or the denial) as JSON


@dataclass(frozen=True)
class PendingStep:
    """A fixed-workflow action awaiting approval."""

    step: str
    action_id: str
    tool: str
    args: dict[str, Any]
    digest: str
    reason: str
    rule_ids: tuple[str, ...]


@dataclass(frozen=True)
class WorkflowCheckpoint:
    """State of a fixed workflow on one thread (Design v3.1 Section 2.4.1; T8).

    Holds the trigger, the LLM's typed judgement and every step's outcome, so the workflow's next
    step can be computed again from the checkpoint alone after an approval.
    """

    thread_id: str
    client_id: str
    agent_id: str
    actor_id: str
    workflow: str
    status: ThreadStatus
    segments: int
    run_id: str
    policy_version: str
    turn: int = 0  # actions proposed so far; each is its own turn (D9)
    trigger: dict[str, Any] = field(default_factory=dict)  # the InboundEmail as JSON
    judgement: dict[str, Any] | None = None  # the LLM's typed result as JSON
    steps: tuple[StepRecord, ...] = ()
    pending: PendingStep | None = None
    llm_calls: int = 0
    tool_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    spend_eur: Decimal = Decimal(0)
    output: str | None = None
    error: str | None = None
    updated_at: datetime | None = None
    revision: int = 0
    history: tuple[str, ...] = ()


class RevisionConflict(RuntimeError):
    """Someone else saved this thread since it was loaded."""


class _Checkpoint(Protocol):
    @property
    def thread_id(self) -> str: ...

    @property
    def revision(self) -> int: ...

    @property
    def run_id(self) -> str: ...


class CheckpointStore[C](Protocol):
    """Load a thread's checkpoint; save it with compare-and-swap on ``revision``."""

    async def get(self, thread_id: str) -> C | None: ...

    async def save(
        self, checkpoint: C, *, expected_revision: int, run_id: str | None = None
    ) -> C: ...


ThreadStateStore = CheckpointStore[ThreadCheckpoint]
WorkflowStateStore = CheckpointStore[WorkflowCheckpoint]


def already_saved(current: _Checkpoint | None, expected_revision: int, run_id: str | None) -> bool:
    """Whether ``current`` is the save ``run_id`` made at ``expected_revision``: the next
    revision, written by the same run. Any later save, or one by another run, is a conflict."""
    return (
        run_id is not None
        and current is not None
        and current.revision == expected_revision + 1
        and current.run_id == run_id
    )


class InMemoryCheckpointStore[C: _Checkpoint]:
    def __init__(self) -> None:
        self._checkpoints: dict[str, C] = {}
        self._lock = asyncio.Lock()

    async def get(self, thread_id: str) -> C | None:
        return self._checkpoints.get(thread_id)

    async def save(self, checkpoint: C, *, expected_revision: int, run_id: str | None = None) -> C:
        """Store ``checkpoint`` if the stored revision is still ``expected_revision`` (0 = new).

        ``run_id`` is the durable run saving it. If that run already made this save, the stored
        checkpoint is returned instead of a conflict: the run was recovered after a crash between
        saving and recording that it had (DBOS GO condition 3)."""
        async with self._lock:
            current = self._checkpoints.get(checkpoint.thread_id)
            if already_saved(current, expected_revision, run_id):
                assert current is not None
                return current
            current_revision = current.revision if current else 0
            if current_revision != expected_revision:
                raise RevisionConflict(
                    f"thread {checkpoint.thread_id} is at revision {current_revision}, "
                    f"not {expected_revision}"
                )
            saved: C = replace(checkpoint, revision=current_revision + 1)  # type: ignore[type-var]
            self._checkpoints[checkpoint.thread_id] = saved
            return saved


class InMemoryThreadStateStore(InMemoryCheckpointStore[ThreadCheckpoint]):
    """Agent-loop checkpoints (T7)."""


class InMemoryWorkflowStateStore(InMemoryCheckpointStore[WorkflowCheckpoint]):
    """Fixed-workflow checkpoints (T8)."""
