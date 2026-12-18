"""Action ledger (Impl. Ch. 8, 14; Design v3.1 Section 2.5 and Annex A.5).

One entry per action ID records where that action has got to, so that it is carried out at most
once whatever is retried or recovered:

* ``CLAIMED``: an executor has taken the action and may be talking to the vendor.
* ``SUCCEEDED`` / ``FAILED``: the outcome is known and recorded. A repeat returns it.
* ``UNKNOWN``: the vendor did not answer, so the effect may or may not have happened. Nothing
  re-sends it; it waits for reconciliation.
* ``COMPENSATED``: a succeeded action was undone by a saga (Impl. Ch. 14; not used in Phase 1).
* ``PENDING``: reserved for a permitted action not yet claimed, when the ledger is persisted
  alongside permits (T9). The in-memory flow claims directly.

Transitions are compare-and-swap: the caller states the state it expects and its fencing token,
and the change fails if either has moved on. Taking over an orphaned claim issues a new token, so
a worker that wakes up late cannot overwrite the outcome (worker fencing).

Every claim is held under a **lease** (DBOS GO condition 4): the worker that holds it and until
when. ``take_over`` succeeds only for the holder itself, or once the lease has expired, so a
worker never reconciles an action another live worker is still carrying out. Of several workers
racing to take over the same orphaned claim, the token compare-and-swap lets exactly one win.

Two implementations share the ``ActionLedger`` interface: the in-memory ledger (the Phase 1
harness store, D17) and ``PostgresActionLedger`` (``execution.postgres_ledger``), where the unique
action ID is a primary key and each transition one conditional UPDATE.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Literal, Protocol

from sme_agent_framework.core.models import ProposedAction, ToolResult

LedgerState = Literal["PENDING", "CLAIMED", "SUCCEEDED", "FAILED", "UNKNOWN", "COMPENSATED"]

TERMINAL: frozenset[LedgerState] = frozenset({"SUCCEEDED", "FAILED", "COMPENSATED"})

ALLOWED_TRANSITIONS: dict[LedgerState, frozenset[LedgerState]] = {
    "PENDING": frozenset({"CLAIMED"}),
    "CLAIMED": frozenset({"SUCCEEDED", "FAILED", "UNKNOWN"}),
    "UNKNOWN": frozenset({"SUCCEEDED", "FAILED"}),
    "SUCCEEDED": frozenset({"COMPENSATED"}),
    "FAILED": frozenset(),
    "COMPENSATED": frozenset(),
}


class LedgerConflict(RuntimeError):
    """A compare-and-swap transition lost: the state or fencing token has moved on, or another
    worker holds a live lease on the entry."""


@dataclass(frozen=True)
class Lease:
    """Who holds a claim, and until when. A worker ID runs in one process at a time (like DBOS's
    ``executor_id``), so a claim held by this worker's ID but not running in this process was
    left behind by its previous process."""

    holder: str
    until: datetime


@dataclass(frozen=True)
class LedgerEntry:
    proposal: ProposedAction
    digest: str
    permit_id: str
    state: LedgerState
    token: int
    claimed_at: datetime
    updated_at: datetime
    result: ToolResult | None = None
    outcome_audited: bool = False
    claimed_by: str | None = None  # the lease holder; None for entries from before leases
    lease_expires_at: datetime | None = None

    @property
    def action_id(self) -> str:
        return self.proposal.action_id

    def held_by_other(self, worker: str, now: datetime) -> bool:
        """Whether another worker holds a live lease on this entry."""
        return (
            self.claimed_by is not None
            and self.claimed_by != worker
            and self.lease_expires_at is not None
            and now < self.lease_expires_at
        )


class ActionLedger(Protocol):
    """What the executor needs from a ledger. See ``InMemoryActionLedger`` for the semantics."""

    async def get(self, action_id: str) -> LedgerEntry | None: ...

    async def claim(
        self, p: ProposedAction, digest: str, permit_id: str, now: datetime, *, lease: Lease
    ) -> tuple[bool, LedgerEntry]: ...

    async def transition(
        self,
        action_id: str,
        *,
        expected: LedgerState,
        new: LedgerState,
        token: int,
        now: datetime,
        result: ToolResult | None = None,
    ) -> LedgerEntry: ...

    async def take_over(
        self, action_id: str, *, token: int, now: datetime, lease: Lease
    ) -> LedgerEntry: ...

    async def mark_audited(self, action_id: str, *, token: int) -> None: ...

    async def in_state(self, state: LedgerState) -> list[LedgerEntry]: ...


class InMemoryActionLedger:
    def __init__(self) -> None:
        self._entries: dict[str, LedgerEntry] = {}
        self._tokens = 0
        self._lock = asyncio.Lock()

    async def get(self, action_id: str) -> LedgerEntry | None:
        return self._entries.get(action_id)

    async def claim(
        self, p: ProposedAction, digest: str, permit_id: str, now: datetime, *, lease: Lease
    ) -> tuple[bool, LedgerEntry]:
        """Claim the action under ``lease``. Returns ``(True, entry)`` for a new claim, or
        ``(False, existing)``.

        Only one caller ever gets ``True`` for an action ID.
        """
        async with self._lock:
            existing = self._entries.get(p.action_id)
            if existing is not None:
                return False, existing
            entry = LedgerEntry(
                proposal=p,
                digest=digest,
                permit_id=permit_id,
                state="CLAIMED",
                token=self._next_token(),
                claimed_at=now,
                updated_at=now,
                claimed_by=lease.holder,
                lease_expires_at=lease.until,
            )
            self._entries[p.action_id] = entry
            return True, entry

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
        async with self._lock:
            entry = self._entries.get(action_id)
            if entry is None:
                raise LedgerConflict(f"no ledger entry for {action_id}")
            if entry.state != expected or entry.token != token:
                raise LedgerConflict(
                    f"{action_id} is {entry.state} (token {entry.token}), "
                    f"not {expected} (token {token})"
                )
            updated = replace(
                entry,
                state=new,
                updated_at=now,
                result=result if result is not None else entry.result,
                outcome_audited=False,
            )
            self._entries[action_id] = updated
            return updated

    async def take_over(
        self, action_id: str, *, token: int, now: datetime, lease: Lease
    ) -> LedgerEntry:
        """Fence out the current holder of a CLAIMED or UNKNOWN entry, for reconciliation, and
        hold it under ``lease``. Refused while another worker's lease is live."""
        async with self._lock:
            entry = self._entries.get(action_id)
            if entry is None or entry.token != token or entry.state not in {"CLAIMED", "UNKNOWN"}:
                raise LedgerConflict(f"cannot take over {action_id}")
            if entry.held_by_other(lease.holder, now):
                raise LedgerConflict(
                    f"{action_id} is held by {entry.claimed_by} until {entry.lease_expires_at}"
                )
            updated = replace(
                entry,
                token=self._next_token(),
                updated_at=now,
                claimed_by=lease.holder,
                lease_expires_at=lease.until,
            )
            self._entries[action_id] = updated
            return updated

    async def mark_audited(self, action_id: str, *, token: int) -> None:
        """Record that the current outcome has been written to the audit log."""
        async with self._lock:
            entry = self._entries.get(action_id)
            if entry is not None and entry.token == token:
                self._entries[action_id] = replace(entry, outcome_audited=True)

    async def in_state(self, state: LedgerState) -> list[LedgerEntry]:
        return [e for e in self._entries.values() if e.state == state]

    def _next_token(self) -> int:
        self._tokens += 1
        return self._tokens
