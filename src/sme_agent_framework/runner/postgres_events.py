"""Postgres event store (Phase 2, P2-1; DBOS GO condition 1).

Same behaviour as ``InMemoryEventStore``, in the ``event`` table (migration 0002). An event is
taken with one ``UPDATE … WHERE taken_at IS NULL``, so it is taken once even across processes,
and a replayed approval does nothing (E6). The UPDATE also records the durable run that took it
(``taken_by``, migration 0004): that run, recovered after a crash, gets the event back (DBOS GO
condition 3).

Putting events: the approval service (``sme_approvals``) and, in Phase 2, intake (P2-3). Taking
them: the runner (``sme_runner``).
"""

from __future__ import annotations

import psycopg
from psycopg.types.json import Jsonb
from pydantic import TypeAdapter

from sme_agent_framework.persistence.postgres import AsyncConn, PostgresStore
from sme_agent_framework.runner.events import (
    AnyEvent,
    ApprovalEvent,
    EventAlreadyProcessed,
    StartEvent,
    UnknownEvent,
)

_EVENT: TypeAdapter[StartEvent | ApprovalEvent] = TypeAdapter(AnyEvent)


class PostgresEventStore(PostgresStore):
    async def put(self, event: StartEvent | ApprovalEvent) -> str:
        async def fn(conn: AsyncConn) -> str:
            try:
                await conn.execute(
                    "INSERT INTO event (event_id, kind, thread_id, body) VALUES (%s, %s, %s, %s)",
                    (
                        event.event_id,
                        event.kind,
                        event.thread_id,
                        Jsonb(event.model_dump(mode="json")),
                    ),
                )
            except psycopg.errors.UniqueViolation:
                raise ValueError(f"event {event.event_id} already exists") from None
            return event.event_id

        return await self._run(fn)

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
        async def fn(conn: AsyncConn) -> StartEvent | ApprovalEvent:
            cur = await conn.execute(
                "UPDATE event SET taken_at = now(), taken_by = %s"
                " WHERE event_id = %s AND taken_at IS NULL RETURNING body",
                (run_id, event_id),
            )
            row = await cur.fetchone()
            if row is not None:
                return _EVENT.validate_python(row[0])
            cur = await conn.execute(
                "SELECT body, taken_by FROM event WHERE event_id = %s", (event_id,)
            )
            taken = await cur.fetchone()
            if taken is None:
                raise UnknownEvent(f"no event {event_id}")
            if run_id is not None and taken[1] == run_id:
                return _EVENT.validate_python(taken[0])  # the same run, recovered
            raise EventAlreadyProcessed(f"event {event_id} was already processed")

        return await self._run(fn)
