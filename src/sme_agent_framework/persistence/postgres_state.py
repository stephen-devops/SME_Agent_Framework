"""Postgres checkpoint stores (Phase 2, P2-1; Impl. Ch. 13; DBOS GO condition 1).

Same behaviour as the in-memory stores in ``persistence.state``, in the ``checkpoint`` table
(migration 0002): one row per (kind, thread), the whole checkpoint as JSON in ``data``, and saves
that are compare-and-swap on ``revision``:

* a new thread (``expected_revision=0``) is ``INSERT … ON CONFLICT DO NOTHING``;
* an existing one is ``UPDATE … WHERE revision = expected``.

Either way, if another writer got there first, nothing is written and ``RevisionConflict`` is
raised, unless that writer was the same durable run making the same save before a crash (DBOS GO
condition 3); it gets the stored checkpoint back. The checkpoint dataclasses are converted to and from JSON with Pydantic's ``TypeAdapter``:
``Decimal`` becomes a string, the conversation bytes (UTF-8 JSON from ``ModelMessagesTypeAdapter``)
a string, and tuples lists, all restored exactly on load.

The runner logs in as (or drops to) ``sme_runner``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Literal

from psycopg.types.json import Jsonb
from pydantic import TypeAdapter

from sme_agent_framework.persistence.postgres import AsyncConn, PostgresStore
from sme_agent_framework.persistence.state import (
    RevisionConflict,
    ThreadCheckpoint,
    WorkflowCheckpoint,
    already_saved,
)

CheckpointKind = Literal["agent_loop", "fixed_workflow"]


class PostgresCheckpointStore[C: (ThreadCheckpoint, WorkflowCheckpoint)](PostgresStore):
    kind: CheckpointKind
    _adapter: TypeAdapter[C]

    async def get(self, thread_id: str) -> C | None:
        async def fn(conn: AsyncConn) -> C | None:
            cur = await conn.execute(
                "SELECT data, revision FROM checkpoint WHERE kind = %s AND thread_id = %s",
                (self.kind, thread_id),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            loaded: C = self._adapter.validate_python(row[0])
            return replace(loaded, revision=row[1])

        return await self._run(fn)

    async def save(self, checkpoint: C, *, expected_revision: int, run_id: str | None = None) -> C:
        """Store ``checkpoint`` if the stored revision is still ``expected_revision`` (0 = new).
        As in memory, the run that already made this save gets the stored checkpoint back."""
        saved: C = replace(checkpoint, revision=expected_revision + 1)
        data: dict[str, Any] = self._adapter.dump_python(saved, mode="json")

        async def fn(conn: AsyncConn) -> C:
            params: tuple[Any, ...] = (saved.revision, saved.status, Jsonb(data), saved.updated_at)
            if expected_revision == 0:
                cur = await conn.execute(
                    "INSERT INTO checkpoint (revision, status, data, updated_at, kind, thread_id)"
                    " VALUES (%s, %s, %s, %s, %s, %s)"
                    " ON CONFLICT (kind, thread_id) DO NOTHING RETURNING revision",
                    (*params, self.kind, saved.thread_id),
                )
            else:
                cur = await conn.execute(
                    "UPDATE checkpoint SET revision = %s, status = %s, data = %s, updated_at = %s"
                    " WHERE kind = %s AND thread_id = %s AND revision = %s RETURNING revision",
                    (*params, self.kind, saved.thread_id, expected_revision),
                )
            if await cur.fetchone() is not None:
                return saved
            cur = await conn.execute(
                "SELECT data FROM checkpoint WHERE kind = %s AND thread_id = %s",
                (self.kind, saved.thread_id),
            )
            row = await cur.fetchone()
            current = self._adapter.validate_python(row[0]) if row is not None else None
            if already_saved(current, expected_revision, run_id):
                assert current is not None
                return current
            raise RevisionConflict(
                f"thread {saved.thread_id} is at revision "
                f"{current.revision if current else 0}, not {expected_revision}"
            )

        return await self._run(fn)


class PostgresThreadStateStore(PostgresCheckpointStore[ThreadCheckpoint]):
    """Agent-loop checkpoints."""

    kind: CheckpointKind = "agent_loop"
    _adapter = TypeAdapter(ThreadCheckpoint)


class PostgresWorkflowStateStore(PostgresCheckpointStore[WorkflowCheckpoint]):
    """Fixed-workflow checkpoints."""

    kind: CheckpointKind = "fixed_workflow"
    _adapter = TypeAdapter(WorkflowCheckpoint)
