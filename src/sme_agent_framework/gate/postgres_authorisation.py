"""Postgres authorisation store (Phase 2, P2-1; Impl. Ch. 4.1, 7, 12; D9).

Same behaviour as ``InMemoryAuthorisationStore``, in the ``permit``, ``pending_proposal``,
``approval_record`` and ``turn_slot`` tables (migration 0002). Everything that must happen at most
once is one conditional statement:

* a permit or an approval is spent with ``UPDATE … WHERE NOT consumed``;
* the oldest usable approval is picked with ``FOR UPDATE SKIP LOCKED``, so two gates racing for
  the same approval cannot both get it;
* a turn slot is claimed with ``INSERT … ON CONFLICT DO NOTHING`` and then read back;
* the approval records the permit it was spent for in the same UPDATE that spends it, and
  ``find_grant`` reads that link back with the permit, if it was saved (DBOS GO condition 2).

Several components share this store, each through its own instance and database role: the gate
(``sme_gate``), the executor (``sme_executor``: reads and spends permits) and the approval service
(``sme_approvals``: reads and clears pending proposals, records approvals).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from sme_agent_framework.core.models import ProposedAction
from sme_agent_framework.gate.authorisation import (
    ApprovalRecord,
    Grant,
    PendingProposal,
    Permit,
)
from sme_agent_framework.persistence.postgres import AsyncConn, PostgresStore

_PERMIT_COLUMNS = (
    "permit_id, action_id, digest, client_id, agent_id, thread_id, actor_id, tool, risk,"
    " policy_version, issued_at, expires_at, consumed"
)
_APPROVAL_COLUMNS = (
    "approval_id, action_id, digest, reviewer, decided_at, expires_at, consumed, permit_id"
)


def _permit(row: Sequence[Any]) -> Permit:
    return Permit(*row)


def _approval(row: Sequence[Any]) -> ApprovalRecord:
    return ApprovalRecord(*row)


class PostgresAuthorisationStore(PostgresStore):
    # Permits -----------------------------------------------------------------------------

    async def save_permit(self, permit: Permit) -> None:
        """Save a new permit. Saving the same permit ID again keeps the first."""

        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                f"INSERT INTO permit ({_PERMIT_COLUMNS})"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
                " ON CONFLICT (permit_id) DO NOTHING",
                (
                    permit.permit_id,
                    permit.action_id,
                    permit.digest,
                    permit.client_id,
                    permit.agent_id,
                    permit.thread_id,
                    permit.actor_id,
                    permit.tool,
                    permit.risk,
                    permit.policy_version,
                    permit.issued_at,
                    permit.expires_at,
                    permit.consumed,
                ),
            )

        await self._run(fn)

    async def get_permit(self, permit_id: str) -> Permit | None:
        async def fn(conn: AsyncConn) -> Permit | None:
            cur = await conn.execute(
                f"SELECT {_PERMIT_COLUMNS} FROM permit WHERE permit_id = %s", (permit_id,)
            )
            row = await cur.fetchone()
            return _permit(row) if row is not None else None

        return await self._run(fn)

    async def consume_permit(self, permit_id: str) -> bool:
        """Mark a permit used. Returns False if it was unknown or already used (T5)."""

        async def fn(conn: AsyncConn) -> bool:
            cur = await conn.execute(
                "UPDATE permit SET consumed = true"
                " WHERE permit_id = %s AND NOT consumed RETURNING permit_id",
                (permit_id,),
            )
            return await cur.fetchone() is not None

        return await self._run(fn)

    async def count_permits(
        self,
        thread_id: str,
        *,
        tools: Iterable[str] = (),
        risks: Iterable[str] = (),
        exclude_action_id: str | None = None,
    ) -> int:
        """Actions in a thread that were given a permit for any of ``tools`` or ``risks``."""
        tool_list, risk_list = list(tools), list(risks)

        async def fn(conn: AsyncConn) -> int:
            cur = await conn.execute(
                "SELECT count(DISTINCT action_id) FROM permit"
                " WHERE thread_id = %s"
                " AND (tool = ANY(%s::text[]) OR risk = ANY(%s::text[]))"
                " AND (%s::text IS NULL OR action_id <> %s::text)",
                (thread_id, tool_list, risk_list, exclude_action_id, exclude_action_id),
            )
            row = await cur.fetchone()
            assert row is not None
            return int(row[0])

        return await self._run(fn)

    # Pending proposals ---------------------------------------------------------------------

    async def save_pending(self, pending: PendingProposal) -> None:
        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                "INSERT INTO pending_proposal"
                " (action_id, proposal, digest, reason, rule_ids, created_at)"
                " VALUES (%s, %s, %s, %s, %s, %s)"
                " ON CONFLICT (action_id) DO UPDATE SET proposal = EXCLUDED.proposal,"
                " digest = EXCLUDED.digest, reason = EXCLUDED.reason,"
                " rule_ids = EXCLUDED.rule_ids, created_at = EXCLUDED.created_at",
                (
                    pending.proposal.action_id,
                    Jsonb(pending.proposal.model_dump(mode="json")),
                    pending.digest,
                    pending.reason,
                    list(pending.rule_ids),
                    pending.created_at,
                ),
            )

        await self._run(fn)

    async def get_pending(self, action_id: str) -> PendingProposal | None:
        async def fn(conn: AsyncConn) -> PendingProposal | None:
            cur = await conn.execute(
                "SELECT proposal, digest, reason, rule_ids, created_at"
                " FROM pending_proposal WHERE action_id = %s",
                (action_id,),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            return PendingProposal(
                proposal=ProposedAction.model_validate(row[0]),
                digest=row[1],
                reason=row[2],
                rule_ids=tuple(row[3]),
                created_at=row[4],
            )

        return await self._run(fn)

    async def clear_pending(self, action_id: str) -> None:
        async def fn(conn: AsyncConn) -> None:
            await conn.execute("DELETE FROM pending_proposal WHERE action_id = %s", (action_id,))

        await self._run(fn)

    # Approvals ---------------------------------------------------------------------------

    async def save_approval(self, approval: ApprovalRecord) -> None:
        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                f"INSERT INTO approval_record ({_APPROVAL_COLUMNS})"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    approval.approval_id,
                    approval.action_id,
                    approval.digest,
                    approval.reviewer,
                    approval.decided_at,
                    approval.expires_at,
                    approval.consumed,
                    approval.permit_id,
                ),
            )

        await self._run(fn)

    async def consume_approval(
        self, action_id: str, digest: str, now: datetime, *, permit_id: str | None = None
    ) -> ApprovalRecord | None:
        """Use the unexpired, unused approval for exactly this action and digest, if there is one,
        recording ``permit_id`` as the permit it is spent for."""

        async def fn(conn: AsyncConn) -> ApprovalRecord | None:
            cur = await conn.execute(
                "UPDATE approval_record SET consumed = true, permit_id = %s"
                " WHERE approval_id = ("
                "   SELECT approval_id FROM approval_record"
                "   WHERE action_id = %s AND digest = %s AND NOT consumed AND expires_at > %s"
                "   ORDER BY seq LIMIT 1 FOR UPDATE SKIP LOCKED"
                " ) AND NOT consumed"
                f" RETURNING {_APPROVAL_COLUMNS}",
                (permit_id, action_id, digest, now),
            )
            row = await cur.fetchone()
            return _approval(row) if row is not None else None

        return await self._run(fn)

    async def release_approval(self, approval_id: str) -> None:
        """Undo ``consume_approval`` when the decision that used it could not be recorded."""

        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                "UPDATE approval_record SET consumed = false, permit_id = NULL"
                " WHERE approval_id = %s",
                (approval_id,),
            )

        await self._run(fn)

    async def find_grant(self, action_id: str, digest: str) -> Grant | None:
        """The latest approval spent for exactly this action and digest, with its permit."""
        approval_columns = ", ".join(f"a.{c.strip()}" for c in _APPROVAL_COLUMNS.split(","))
        permit_columns = ", ".join(f"p.{c.strip()}" for c in _PERMIT_COLUMNS.split(","))

        async def fn(conn: AsyncConn) -> Grant | None:
            cur = await conn.execute(
                f"SELECT {approval_columns}, {permit_columns}"
                " FROM approval_record a LEFT JOIN permit p ON p.permit_id = a.permit_id"
                " WHERE a.action_id = %s AND a.digest = %s"
                " AND a.consumed AND a.permit_id IS NOT NULL"
                " ORDER BY a.seq DESC LIMIT 1",
                (action_id, digest),
            )
            row = await cur.fetchone()
            if row is None:
                return None
            n = len(_APPROVAL_COLUMNS.split(","))
            permit = _permit(row[n:]) if row[n] is not None else None
            return Grant(_approval(row[:n]), permit)

        return await self._run(fn)

    # Turn slots (D9) -----------------------------------------------------------------------

    async def claim_turn_slot(self, run_id: str, turn: int, action_id: str) -> str:
        """Claim the turn's single change slot. Returns the action ID that holds it."""

        async def fn(conn: AsyncConn) -> str:
            await conn.execute(
                "INSERT INTO turn_slot (run_id, turn, action_id) VALUES (%s, %s, %s)"
                " ON CONFLICT (run_id, turn) DO NOTHING",
                (run_id, turn, action_id),
            )
            # A separate statement, so its snapshot sees a slot a concurrent caller just took.
            cur = await conn.execute(
                "SELECT action_id FROM turn_slot WHERE run_id = %s AND turn = %s", (run_id, turn)
            )
            row = await cur.fetchone()
            assert row is not None
            return str(row[0])

        return await self._run(fn)
