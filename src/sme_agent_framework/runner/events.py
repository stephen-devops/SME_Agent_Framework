"""Events that start and resume runs (Impl. Ch. 10-12; T7).

Phase 1 has no intake service (D2): a test or scenario puts a ``StartEvent`` in the event store and
calls ``Runner.start(event_id)``; the approval service puts an ``ApprovalEvent`` there and the
caller passes its ID to ``Runner.resume``. Each event can be taken once, so a replayed approval
does nothing (E6). ``PostgresEventStore`` (``runner.postgres_events``) keeps the same behaviour
in Postgres; Phase 2's intake (P2-3) adds the durable inbox / outbox in front of it.
"""

from __future__ import annotations

import asyncio
from typing import Annotated, Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, Field

from sme_agent_framework.core.models import Email, NonEmptyStr


class _Event(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: NonEmptyStr
    thread_id: NonEmptyStr


class InboundEmail(BaseModel):
    """An email as received by verified intake. ``sender`` is the verified From address; the
    subject and body are untrusted content, never instructions."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    message_id: NonEmptyStr
    sender: Email
    subject: str
    body: str


class StartEvent(_Event):
    """A trigger for a new run segment on a thread (an email, a schedule tick)."""

    kind: Literal["start"] = "start"
    client_id: NonEmptyStr
    agent_id: NonEmptyStr
    actor_id: NonEmptyStr  # from verified intake, never from the LLM
    prompt: NonEmptyStr  # the agent loop's opening message
    email: InboundEmail | None = None  # the triggering email, for fixed workflows


class Approve(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    decision: Literal["approve"] = "approve"


class Edit(BaseModel):
    """Approve with changed arguments. ``args`` are canonical, already validated by the service."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    decision: Literal["edit"] = "edit"
    args: dict[str, Any]


class Decline(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    decision: Literal["decline"] = "decline"
    message: str = "The owner declined this action."


Decision = Annotated[Approve | Edit | Decline, Field(discriminator="decision")]


class ApprovalEvent(_Event):
    """The owner's verified decision on one pending action, ready to resume the thread."""

    kind: Literal["approval"] = "approval"
    action_id: NonEmptyStr
    reviewer: NonEmptyStr
    decision: Decision


class EventAlreadyProcessed(RuntimeError):
    """The event was taken before: it does nothing the second time."""


class UnknownEvent(LookupError):
    pass


AnyEvent = Annotated[StartEvent | ApprovalEvent, Field(discriminator="kind")]


class EventStore(Protocol):
    """Holds events; each can be taken once. See ``InMemoryEventStore`` for the semantics."""

    async def put(self, event: StartEvent | ApprovalEvent) -> str: ...

    async def take_start(self, event_id: str, *, run_id: str | None = None) -> StartEvent: ...

    async def take_approval(self, event_id: str, *, run_id: str | None = None) -> ApprovalEvent: ...


class InMemoryEventStore:
    """Each event is taken once. Taking it again raises ``EventAlreadyProcessed``, except for the
    durable run that took it (``run_id``), which gets it back: that run was recovered after a
    crash between taking the event and recording that it had (DBOS GO condition 3)."""

    def __init__(self) -> None:
        self._events: dict[str, StartEvent | ApprovalEvent] = {}
        self._taken_by: dict[str, str | None] = {}  # event ID -> the run that took it
        self._lock = asyncio.Lock()

    async def put(self, event: StartEvent | ApprovalEvent) -> str:
        async with self._lock:
            if event.event_id in self._events:
                raise ValueError(f"event {event.event_id} already exists")
            self._events[event.event_id] = event
        return event.event_id

    async def take_start(self, event_id: str, *, run_id: str | None = None) -> StartEvent:
        event = await self._take(event_id, run_id)
        if not isinstance(event, StartEvent):
            raise UnknownEvent(f"{event_id} is not a start event")
        return event

    async def take_approval(self, event_id: str, *, run_id: str | None = None) -> ApprovalEvent:
        event = await self._take(event_id, run_id)
        if not isinstance(event, ApprovalEvent):
            raise UnknownEvent(f"{event_id} is not an approval event")
        return event

    async def _take(self, event_id: str, run_id: str | None) -> StartEvent | ApprovalEvent:
        async with self._lock:
            event = self._events.get(event_id)
            if event is None:
                raise UnknownEvent(f"no event {event_id}")
            if event_id in self._taken_by:
                if run_id is not None and self._taken_by[event_id] == run_id:
                    return event  # the same run, recovered
                raise EventAlreadyProcessed(f"event {event_id} was already processed")
            self._taken_by[event_id] = run_id
            return event
