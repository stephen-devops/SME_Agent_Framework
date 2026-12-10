"""ApprovalService: the owner's decision on a pending proposal (Impl. Ch. 12; D11; T7).

Phase 1 builds the decision path. Reviewer sign-in, signed links, the approver chain and
unattended escalation are Phase 2; here the caller states who the reviewer is and the service
checks that person holds the agent's owner role (approver or deputy) in the client file.

``decide`` in order:

1. The action must be awaiting approval on this thread (the gate saved the pending proposal).
2. The reviewer must be the owner role's approver or deputy.
3. Approve: an approval is bound to the pending proposal's exact digest.
   Edit: the new arguments are validated against the tool's schema and the approval is bound to
   the edited proposal's digest. On resume the gate judges the edited proposal afresh: a hard
   limit still denies (E5).
   Decline: nothing is approved.
4. The decision is written to the audit log first. If that fails, nothing is recorded and the
   caller gets ``AuditUnavailable``.
5. The approval is stored (single use, with an expiry), the pending proposal is cleared, so a
   second decision on the same request is refused, and an ``ApprovalEvent`` is published for the
   runner to resume the thread.

An approval only resolves an ask. It never overrides a deny, and it is only used when the gate,
on resume, sees exactly the approved digest within the expiry (Impl. Ch. 7, 9).
"""

from __future__ import annotations

import secrets
from datetime import datetime, timedelta
from typing import Any

from sme_agent_framework.connectors.catalogue import InvalidArguments, ToolRegistry
from sme_agent_framework.core.interfaces import AuditSink, Clock, ConfigSource
from sme_agent_framework.core.models import AuditEntry, ProposedAction, RunContextData
from sme_agent_framework.gate.authorisation import ApprovalRecord, InMemoryAuthorisationStore
from sme_agent_framework.runner.events import (
    ApprovalEvent,
    Approve,
    Decision,
    Decline,
    Edit,
    InMemoryEventStore,
)

DEFAULT_APPROVAL_TTL = timedelta(hours=4)


class ApprovalRejected(Exception):
    """The decision was not accepted. Nothing was recorded."""


class ApprovalService:
    def __init__(
        self,
        *,
        registry: ToolRegistry,
        config_source: ConfigSource,
        store: InMemoryAuthorisationStore,
        events: InMemoryEventStore,
        audit: AuditSink,
        clock: Clock,
        approval_ttl: timedelta = DEFAULT_APPROVAL_TTL,
    ):
        if approval_ttl <= timedelta(0):
            raise ValueError("approval_ttl must be positive")
        self._registry = registry
        self._config_source = config_source
        self._store = store
        self._events = events
        self._audit = audit
        self._clock = clock
        self._ttl = approval_ttl

    async def decide(
        self, *, thread_id: str, action_id: str, reviewer: str, decision: Decision
    ) -> str:
        """Record the reviewer's decision. Returns the ID of the ApprovalEvent to resume with."""
        now = self._clock()
        pending = await self._store.get_pending(action_id)
        if pending is None or pending.proposal.thread_id != thread_id:
            raise ApprovalRejected(f"{action_id} is not awaiting approval on {thread_id}")
        proposal = pending.proposal
        self._check_reviewer(proposal, reviewer)

        approved: ProposedAction | None = None
        payload: dict[str, Any] = {
            "decision": decision.decision,
            "reviewer": reviewer,
            "tool": proposal.tool,
            "proposed_digest": pending.digest,
        }
        match decision:
            case Approve():
                approved = proposal
            case Edit():
                approved = self._edited(proposal, decision.args)
                decision = Edit(args=approved.args)  # canonical form, as the gate will see it
                payload["edited_args"] = approved.args
            case Decline():
                payload["message"] = decision.message

        approval: ApprovalRecord | None = None
        if approved is not None:
            approval = ApprovalRecord(
                approval_id="approval_" + secrets.token_urlsafe(16),
                action_id=action_id,
                digest=approved.action_digest(),
                reviewer=reviewer,
                decided_at=now,
                expires_at=now + self._ttl,
            )
            payload |= {
                "approval_id": approval.approval_id,
                "approved_digest": approval.digest,
                "expires_at": approval.expires_at.isoformat(),
            }

        await self._audit.append(self._entry(proposal, now, payload))  # raises: nothing recorded

        if approval is not None:
            await self._store.save_approval(approval)
        await self._store.clear_pending(action_id)
        event = ApprovalEvent(
            event_id="approval-event-" + secrets.token_hex(8),
            thread_id=thread_id,
            action_id=action_id,
            reviewer=reviewer,
            decision=decision,
        )
        return await self._events.put(event)

    def _check_reviewer(self, proposal: ProposedAction, reviewer: str) -> None:
        config = self._config_source(proposal.agent_id)
        if config is None or config.client.client != proposal.client_id:
            raise ApprovalRejected(f"agent {proposal.agent_id!r} is not configured")
        role = config.client.roles.get(config.agent.owner)
        allowed = {r.lower() for r in (role.approver, role.deputy) if r} if role else set()
        if reviewer.strip().lower() not in allowed:
            raise ApprovalRejected(f"{reviewer} may not approve actions for this agent")

    def _edited(self, proposal: ProposedAction, args: dict[str, Any]) -> ProposedAction:
        context = RunContextData(
            client_id=proposal.client_id,
            agent_id=proposal.agent_id,
            thread_id=proposal.thread_id,
            run_id=proposal.run_id,
            actor_id=proposal.actor_id,
            policy_version=proposal.policy_version,
        )
        try:
            return self._registry.proposal(
                context,
                proposal.action_id,
                proposal.tool,
                args,
                turn=proposal.turn,
                action_id=proposal.action_id,
            )
        except InvalidArguments as exc:
            raise ApprovalRejected(f"edited arguments are not valid: {exc}") from None

    @staticmethod
    def _entry(p: ProposedAction, now: datetime, payload: dict[str, Any]) -> AuditEntry:
        return AuditEntry(
            kind="approval",
            client_id=p.client_id,
            agent_id=p.agent_id,
            thread_id=p.thread_id,
            run_id=p.run_id,
            action_id=p.action_id,
            policy_version=p.policy_version,
            created_at=now,
            payload=payload,
        )
