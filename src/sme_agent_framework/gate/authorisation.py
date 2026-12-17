"""Authorisation store: permits, pending proposals, approvals and turn slots (Impl. Ch. 4.1, 7).

* A **permit** is the gate's record that one exact action, with its exact arguments, is cleared to
  run. It is bound to the action digest, client, agent, actor, tool and policy version, expires
  quickly and is used once. A GateDecision alone cannot authorise anything: the executor (T5)
  looks the permit up here and checks it against the proposal it is actually given.
* A **pending proposal** is recorded when the gate asks (D11). The runner sends the request.
* An **approval** is the trusted record of an owner's decision on one exact proposal digest. The
  approval service (T7) writes it; the gate consumes it when it re-evaluates the proposal, and
  records on it the permit it was spent for. That link is the **grant**: if the gate is judged
  again for the same action and digest (a worker died before DBOS recorded the decision), it finds
  the grant and returns the same permit instead of asking the owner again (DBOS GO condition 2).
* A **turn slot** holds the one change-making action allowed per turn (D9).

Two implementations share the ``AuthorisationStore`` interface: the in-memory store (unit tests
and the in-memory harness) and ``PostgresAuthorisationStore`` (``gate.postgres_authorisation``).
"""

from __future__ import annotations

import asyncio
import secrets
from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Protocol

from sme_agent_framework.core.models import ProposedAction, Risk


@dataclass(frozen=True)
class Permit:
    permit_id: str
    action_id: str
    digest: str
    client_id: str
    agent_id: str
    thread_id: str
    actor_id: str
    tool: str
    risk: Risk
    policy_version: str
    issued_at: datetime
    expires_at: datetime
    consumed: bool = False


@dataclass(frozen=True)
class PendingProposal:
    """A proposal the gate asked about, stored exactly as judged (Impl. Ch. 12)."""

    proposal: ProposedAction
    digest: str
    reason: str
    rule_ids: tuple[str, ...]
    created_at: datetime


@dataclass(frozen=True)
class ApprovalRecord:
    """An owner's approval of one exact proposal digest. Single use, with an expiry."""

    approval_id: str
    action_id: str
    digest: str
    reviewer: str
    decided_at: datetime
    expires_at: datetime
    consumed: bool = False
    permit_id: str | None = None  # the permit it was spent for, set when consumed


@dataclass(frozen=True)
class Grant:
    """An approval spent for one action and digest, and the permit it paid for.

    ``permit`` is None if the gate stopped after spending the approval but before saving the
    permit (a crash). A saved permit means its decision was audited: the gate saves the permit
    only after the audit entry is written.
    """

    approval: ApprovalRecord
    permit: Permit | None


def new_permit_id() -> str:
    """Opaque, unguessable permit identifier."""
    return "permit_" + secrets.token_urlsafe(24)


class AuthorisationStore(Protocol):
    """What the gate, executor, rules and approval service need. See the in-memory store."""

    async def save_permit(self, permit: Permit) -> None: ...

    async def get_permit(self, permit_id: str) -> Permit | None: ...

    async def consume_permit(self, permit_id: str) -> bool: ...

    async def count_permits(
        self,
        thread_id: str,
        *,
        tools: Iterable[str] = (),
        risks: Iterable[str] = (),
        exclude_action_id: str | None = None,
    ) -> int: ...

    async def save_pending(self, pending: PendingProposal) -> None: ...

    async def get_pending(self, action_id: str) -> PendingProposal | None: ...

    async def clear_pending(self, action_id: str) -> None: ...

    async def save_approval(self, approval: ApprovalRecord) -> None: ...

    async def consume_approval(
        self, action_id: str, digest: str, now: datetime, *, permit_id: str | None = None
    ) -> ApprovalRecord | None: ...

    async def release_approval(self, approval_id: str) -> None: ...

    async def find_grant(self, action_id: str, digest: str) -> Grant | None: ...

    async def claim_turn_slot(self, run_id: str, turn: int, action_id: str) -> str: ...


class InMemoryAuthorisationStore:
    def __init__(self) -> None:
        self._permits: dict[str, Permit] = {}
        self._pending: dict[str, PendingProposal] = {}
        self._approvals: dict[str, ApprovalRecord] = {}
        self._turn_slots: dict[tuple[str, int], str] = {}
        self._lock = asyncio.Lock()

    # Permits -----------------------------------------------------------------------------

    async def save_permit(self, permit: Permit) -> None:
        """Save a new permit. Saving the same permit ID again keeps the first (a re-issue after a
        crash reuses the recorded ID)."""
        self._permits.setdefault(permit.permit_id, permit)

    async def get_permit(self, permit_id: str) -> Permit | None:
        return self._permits.get(permit_id)

    async def consume_permit(self, permit_id: str) -> bool:
        """Mark a permit used. Returns False if it was unknown or already used (T5)."""
        async with self._lock:
            permit = self._permits.get(permit_id)
            if permit is None or permit.consumed:
                return False
            self._permits[permit_id] = replace(permit, consumed=True)
            return True

    async def count_permits(
        self,
        thread_id: str,
        *,
        tools: Iterable[str] = (),
        risks: Iterable[str] = (),
        exclude_action_id: str | None = None,
    ) -> int:
        """Actions in a thread that were given a permit for any of ``tools`` or ``risks``.

        Counts each action once, however many permits it received, and counts cleared actions
        rather than confirmed effects, so a rate limit errs on the strict side.
        """
        tool_set, risk_set = set(tools), set(risks)
        actions = {
            p.action_id
            for p in self._permits.values()
            if p.thread_id == thread_id
            and (p.tool in tool_set or p.risk in risk_set)
            and p.action_id != exclude_action_id
        }
        return len(actions)

    # Pending proposals ---------------------------------------------------------------------

    async def save_pending(self, pending: PendingProposal) -> None:
        self._pending[pending.proposal.action_id] = pending

    async def get_pending(self, action_id: str) -> PendingProposal | None:
        return self._pending.get(action_id)

    async def clear_pending(self, action_id: str) -> None:
        self._pending.pop(action_id, None)

    # Approvals ---------------------------------------------------------------------------

    async def save_approval(self, approval: ApprovalRecord) -> None:
        self._approvals[approval.approval_id] = approval

    async def consume_approval(
        self, action_id: str, digest: str, now: datetime, *, permit_id: str | None = None
    ) -> ApprovalRecord | None:
        """Use the unexpired, unused approval for exactly this action and digest, if there is one,
        recording ``permit_id`` as the permit it is spent for."""
        async with self._lock:
            for approval in self._approvals.values():
                if (
                    approval.action_id == action_id
                    and approval.digest == digest
                    and not approval.consumed
                    and now < approval.expires_at
                ):
                    used = replace(approval, consumed=True, permit_id=permit_id)
                    self._approvals[approval.approval_id] = used
                    return used
            return None

    async def release_approval(self, approval_id: str) -> None:
        """Undo ``consume_approval`` when the decision that used it could not be recorded."""
        async with self._lock:
            approval = self._approvals.get(approval_id)
            if approval is not None:
                self._approvals[approval_id] = replace(approval, consumed=False, permit_id=None)

    async def find_grant(self, action_id: str, digest: str) -> Grant | None:
        """The latest approval spent for exactly this action and digest, with its permit."""
        spent = [
            a
            for a in self._approvals.values()
            if a.action_id == action_id
            and a.digest == digest
            and a.consumed
            and a.permit_id is not None
        ]
        if not spent:
            return None
        approval = spent[-1]
        assert approval.permit_id is not None
        return Grant(approval, self._permits.get(approval.permit_id))

    # Turn slots (D9) -----------------------------------------------------------------------

    async def claim_turn_slot(self, run_id: str, turn: int, action_id: str) -> str:
        """Claim the turn's single change slot. Returns the action ID that holds it."""
        async with self._lock:
            return self._turn_slots.setdefault((run_id, turn), action_id)
