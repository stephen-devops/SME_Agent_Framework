"""Postgres action ledger (Phase 2, P2-1; Impl. Ch. 8, 14; DBOS GO condition 1).

Same behaviour as ``InMemoryActionLedger``, held in the ``action_ledger`` table (migration 0002),
so an action's progress survives the process that claimed it:

* ``claim`` is one ``INSERT … ON CONFLICT DO NOTHING``: only one caller ever wins an action ID.
* ``transition`` is one ``UPDATE … WHERE state = expected AND token = token``.
* ``take_over`` draws a new token from ``action_ledger_token_seq``, fencing out the old holder,
  in one ``UPDATE`` that also checks the lease (``claimed_by``, ``lease_expires_at``, migration
  0005): only the holder, or anyone once the lease has expired, can take over.

The executor logs in as (or drops to) ``sme_executor``.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from sme_agent_framework.core.models import ProposedAction, ToolResult
from sme_agent_framework.execution.idempotency import (
    ALLOWED_TRANSITIONS,
    Lease,
    LedgerConflict,
    LedgerEntry,
    LedgerState,
)
from sme_agent_framework.persistence.postgres import AsyncConn, PostgresStore

_COLUMNS = (
    "proposal, digest, permit_id, state, token, claimed_at, updated_at, result, outcome_audited,"
    " claimed_by, lease_expires_at"
)


def _entry(row: Sequence[Any]) -> LedgerEntry:
    return LedgerEntry(
        proposal=ProposedAction.model_validate(row[0]),
        digest=row[1],
        permit_id=row[2],
        state=row[3],
        token=row[4],
        claimed_at=row[5],
        updated_at=row[6],
        result=ToolResult.model_validate(row[7]) if row[7] is not None else None,
        outcome_audited=row[8],
        claimed_by=row[9],
        lease_expires_at=row[10],
    )


class PostgresActionLedger(PostgresStore):
    async def get(self, action_id: str) -> LedgerEntry | None:
        async def fn(conn: AsyncConn) -> LedgerEntry | None:
            return await _get(conn, action_id)

        return await self._run(fn)

    async def claim(
        self, p: ProposedAction, digest: str, permit_id: str, now: datetime, *, lease: Lease
    ) -> tuple[bool, LedgerEntry]:
        """Claim the action under ``lease``. Returns ``(True, entry)`` for a new claim, or
        ``(False, existing)``."""

        async def fn(conn: AsyncConn) -> tuple[bool, LedgerEntry]:
            cur = await conn.execute(
                "INSERT INTO action_ledger"
                " (action_id, proposal, digest, permit_id, state, claimed_at, updated_at,"
                " claimed_by, lease_expires_at)"
                " VALUES (%s, %s, %s, %s, 'CLAIMED', %s, %s, %s, %s)"
                f" ON CONFLICT (action_id) DO NOTHING RETURNING {_COLUMNS}",
                (
                    p.action_id,
                    Jsonb(p.model_dump(mode="json")),
                    digest,
                    permit_id,
                    now,
                    now,
                    lease.holder,
                    lease.until,
                ),
            )
            row = await cur.fetchone()
            if row is not None:
                return True, _entry(row)
            # Rows are never deleted, so the entry that beat us is there to read.
            existing = await _get(conn, p.action_id)
            assert existing is not None
            return False, existing

        return await self._run(fn)

    async def transition(
        self,
        action_id: str,
        *,
        expected: LedgerState,
        new: LedgerState,
        token: int,
        now: datetime,
        result: ToolResult | None = None,
    ) -> LedgerEntry:
        """Move an entry from ``expected`` to ``new`` if it is still held with ``token``."""
        if new not in ALLOWED_TRANSITIONS[expected]:
            raise ValueError(f"ledger transition {expected} -> {new} is not allowed")
        result_json = Jsonb(result.model_dump(mode="json")) if result is not None else None

        async def fn(conn: AsyncConn) -> LedgerEntry:
            cur = await conn.execute(
                "UPDATE action_ledger SET state = %s, updated_at = %s,"
                " result = COALESCE(%s, result), outcome_audited = false"
                f" WHERE action_id = %s AND state = %s AND token = %s RETURNING {_COLUMNS}",
                (new, now, result_json, action_id, expected, token),
            )
            row = await cur.fetchone()
            if row is not None:
                return _entry(row)
            current = await _get(conn, action_id)
            if current is None:
                raise LedgerConflict(f"no ledger entry for {action_id}")
            raise LedgerConflict(
                f"{action_id} is {current.state} (token {current.token}), "
                f"not {expected} (token {token})"
            )

        return await self._run(fn)

    async def take_over(
        self, action_id: str, *, token: int, now: datetime, lease: Lease
    ) -> LedgerEntry:
        """Fence out the current holder of a CLAIMED or UNKNOWN entry, for reconciliation, and
        hold it under ``lease``. Refused while another worker's lease is live."""

        async def fn(conn: AsyncConn) -> LedgerEntry:
            cur = await conn.execute(
                "UPDATE action_ledger"
                " SET token = nextval('action_ledger_token_seq'), updated_at = %s,"
                " claimed_by = %s, lease_expires_at = %s"
                " WHERE action_id = %s AND token = %s AND state IN ('CLAIMED', 'UNKNOWN')"
                " AND (claimed_by IS NULL OR claimed_by = %s"
                " OR lease_expires_at IS NULL OR lease_expires_at <= %s)"
                f" RETURNING {_COLUMNS}",
                (now, lease.holder, lease.until, action_id, token, lease.holder, now),
            )
            row = await cur.fetchone()
            if row is not None:
                return _entry(row)
            current = await _get(conn, action_id)
            if current is not None and current.held_by_other(lease.holder, now):
                raise LedgerConflict(
                    f"{action_id} is held by {current.claimed_by} until {current.lease_expires_at}"
                )
            raise LedgerConflict(f"cannot take over {action_id}")

        return await self._run(fn)

    async def mark_audited(self, action_id: str, *, token: int) -> None:
        """Record that the current outcome has been written to the audit log."""

        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                "UPDATE action_ledger SET outcome_audited = true"
                " WHERE action_id = %s AND token = %s",
                (action_id, token),
            )

        await self._run(fn)

    async def in_state(self, state: LedgerState) -> list[LedgerEntry]:
        async def fn(conn: AsyncConn) -> list[LedgerEntry]:
            cur = await conn.execute(
                f"SELECT {_COLUMNS} FROM action_ledger WHERE state = %s ORDER BY claimed_at",
                (state,),
            )
            return [_entry(row) for row in await cur.fetchall()]

        return await self._run(fn)


async def _get(conn: AsyncConn, action_id: str) -> LedgerEntry | None:
    cur = await conn.execute(
        f"SELECT {_COLUMNS} FROM action_ledger WHERE action_id = %s", (action_id,)
    )
    row = await cur.fetchone()
    return _entry(row) if row is not None else None
