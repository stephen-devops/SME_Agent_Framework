"""SMEGate: the single deterministic gate every proposed action passes through (Impl. Ch. 7;
Design v3.1 Section 2.6).

Order of evaluation for one proposal:

1. Reload the agent's current configuration. Unknown agent, wrong client or disabled agent: deny.
2. Check the proposal against the trusted registry: unknown tool or a risk class that does not
   match the catalogue: deny.
3. **Allowlist**: a tool not listed for the agent is denied before any rule runs (E3).
4. Policy version changed since the proposal was built: deny, so it is proposed again.
5. Re-validate the arguments against the tool's schema.
6. **One change per turn** (D9): the first change-making proposal in a turn takes the turn's slot;
   any other change-making proposal in that turn is deferred (denied with rule
   ``one_change_per_turn`` and asked to propose it again). Reads are not limited.
7. Apply every rule that covers the tool. A rule may abstain. Strictest verdict wins:
   deny beats ask beats allow. A rule that fails to run (for example, facts unavailable) denies.
8. **Default** (D8): if no rule gave a verdict, deny money, delete and external_message tools;
   allow reads and internal writes.
9. An ask is turned into an allow only by an approval of exactly this action and digest.
   Denials are never overridden. First the gate looks for a **grant**: an approval already spent
   for this action and digest (DBOS GO condition 2). That happens when a worker died after the
   gate decided but before DBOS recorded the decision, so the decision is made again:

   * the grant's permit was saved and has not expired: return that permit unchanged. A permit is
     saved only after its decision is audited, so nothing new is recorded;
   * the permit was never saved (the worker died in between): issue it again under the same
     permit ID, recorded with ``"recovered": true``, as long as the approval has not expired.

   Otherwise it spends an unused, unexpired approval, recording on it the permit being issued.
10. Record the decision through AuditSink. If it cannot be recorded, deny, issue nothing and
    return any approval spent by this call.
    Then store the permit (allow) or the pending proposal (ask). The permit is stored last, so a
    saved permit always has its decision in the audit log.

The gate never calls a connector, holds no write credentials and never trusts the LLM's account of
a fact: business facts come only from the FactsProvider.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from sme_agent_framework.connectors.catalogue import InvalidArguments, ToolRegistry
from sme_agent_framework.core.interfaces import AuditSink, Clock, ConfigSource, FactsProvider
from sme_agent_framework.core.models import (
    HIGH_RISK,
    AuditEntry,
    GateDecision,
    ProposedAction,
    Verdict,
)
from sme_agent_framework.gate.authorisation import (
    ApprovalRecord,
    AuthorisationStore,
    PendingProposal,
    Permit,
    new_permit_id,
)
from sme_agent_framework.gate.rules import STRICTNESS, RuleContext, RuleVerdict, build_rules

DEFAULT_PERMIT_TTL = timedelta(minutes=5)

# Built-in rule identifiers, recorded in decisions and audit entries.
UNKNOWN_AGENT = "unknown_agent"
WRONG_CLIENT = "wrong_client"
AGENT_DISABLED = "agent_disabled"
UNKNOWN_TOOL = "unknown_tool"
RISK_MISMATCH = "risk_mismatch"
ALLOWLIST = "allowlist"
POLICY_CHANGED = "policy_changed"
INVALID_ARGUMENTS = "invalid_arguments"
ONE_CHANGE_PER_TURN = "one_change_per_turn"
DEFAULT = "default"
AUDIT_UNAVAILABLE = "audit_unavailable"


@dataclass
class _Judgement:
    verdict: Verdict
    reason: str
    rule_ids: list[str]
    rule_verdicts: list[RuleVerdict] = field(default_factory=list)


def _single(verdict: Verdict, rule: str, reason: str) -> _Judgement:
    return _Judgement(verdict, reason, [rule])


def _approved(judgement: _Judgement, approval: ApprovalRecord) -> _Judgement:
    """An ask resolved by the owner's approval. The same inputs always give the same decision,
    so a decision made again after a crash reads exactly like the first."""
    return _Judgement(
        "allow",
        f"approved by {approval.reviewer} ({judgement.reason})",
        [*judgement.rule_ids, f"approval:{approval.approval_id}"],
        judgement.rule_verdicts,
    )


class SMEGate:
    def __init__(
        self,
        *,
        registry: ToolRegistry,
        config_source: ConfigSource,
        facts: FactsProvider,
        store: AuthorisationStore,
        audit: AuditSink,
        clock: Clock,
        permit_ttl: timedelta = DEFAULT_PERMIT_TTL,
    ):
        if permit_ttl <= timedelta(0):
            raise ValueError("permit_ttl must be positive")
        self._registry = registry
        self._config_source = config_source
        self._facts = facts
        self._store = store
        self._audit = audit
        self._clock = clock
        self._permit_ttl = permit_ttl

    async def evaluate(self, p: ProposedAction) -> GateDecision:
        now = self._now()
        digest = p.action_digest()
        judgement = await self._judge(p, now)

        approval: ApprovalRecord | None = None
        spent_here = False  # this call spent the approval (and returns it if not recorded)
        recovered = False  # re-issuing a permit whose save was interrupted
        if judgement.verdict == "ask":
            grant = await self._store.find_grant(p.action_id, digest)
            if grant is not None and grant.permit is not None:
                if now < grant.permit.expires_at:
                    # Decided, audited and issued before: the same answer, nothing new recorded.
                    approved = _approved(judgement, grant.approval)
                    return GateDecision(
                        verdict="allow",
                        reason=approved.reason,
                        rule_ids=approved.rule_ids,
                        permit_id=grant.permit.permit_id,
                    )
            elif grant is not None and now < grant.approval.expires_at:
                approval, recovered = grant.approval, True
            if approval is None:
                approval = await self._store.consume_approval(
                    p.action_id, digest, now, permit_id=new_permit_id()
                )
                spent_here = approval is not None
            if approval is not None:
                judgement = _approved(judgement, approval)
        approval_id = approval.approval_id if approval is not None else None

        permit: Permit | None = None
        if judgement.verdict == "allow":
            permit = Permit(
                permit_id=(approval.permit_id if approval else None) or new_permit_id(),
                action_id=p.action_id,
                digest=digest,
                client_id=p.client_id,
                agent_id=p.agent_id,
                thread_id=p.thread_id,
                actor_id=p.actor_id,
                tool=p.tool,
                risk=p.risk,
                policy_version=p.policy_version,
                issued_at=now,
                expires_at=now + self._permit_ttl,
            )

        entry = AuditEntry(
            kind="decision",
            client_id=p.client_id,
            agent_id=p.agent_id,
            thread_id=p.thread_id,
            run_id=p.run_id,
            action_id=p.action_id,
            policy_version=p.policy_version,
            created_at=now,
            payload=self._audit_payload(p, digest, judgement, permit, approval_id),
        )
        if recovered:
            entry.payload["recovered"] = True
        try:
            await self._audit.append(entry)
        except Exception:  # noqa: BLE001 - any audit failure must fail closed
            # No decision is acted on unless it is recorded (T6; Impl. Ch. 15), and an
            # approval is not spent on a decision that was never acted on.
            if spent_here and approval_id is not None:
                await self._store.release_approval(approval_id)
            return GateDecision(
                verdict="deny",
                reason="the decision could not be recorded in the audit log",
                rule_ids=[AUDIT_UNAVAILABLE],
            )

        if permit is not None:
            await self._store.save_permit(permit)
        if judgement.verdict == "ask":
            await self._store.save_pending(
                PendingProposal(p, digest, judgement.reason, tuple(judgement.rule_ids), now)
            )
        else:
            await self._store.clear_pending(p.action_id)

        return GateDecision(
            verdict=judgement.verdict,
            reason=judgement.reason,
            rule_ids=judgement.rule_ids,
            permit_id=permit.permit_id if permit else None,
        )

    async def _judge(self, p: ProposedAction, now: datetime) -> _Judgement:
        config = self._config_source(p.agent_id)
        if config is None:
            return _single("deny", UNKNOWN_AGENT, f"agent {p.agent_id!r} is not configured")
        if p.client_id != config.client.client:
            return _single("deny", WRONG_CLIENT, "the proposal is for a different client")
        if not config.agent.enabled:
            return _single("deny", AGENT_DISABLED, f"agent {p.agent_id!r} is disabled")

        if p.tool not in self._registry:
            return _single("deny", UNKNOWN_TOOL, f"{p.tool} is not a registered tool")
        spec = self._registry.get(p.tool)
        if p.risk != spec.risk:
            return _single(
                "deny", RISK_MISMATCH, f"{p.tool} is registered as {spec.risk}, not {p.risk}"
            )

        if p.tool not in config.agent.tools:
            return _single("deny", ALLOWLIST, f"{p.tool} is not available to this agent")

        if p.policy_version != config.policy.policy_version:
            return _single(
                "deny",
                POLICY_CHANGED,
                f"policy changed from {p.policy_version} to {config.policy.policy_version}; "
                "propose the action again",
            )

        try:
            args = self._registry.validate_args(p.tool, p.args)
        except InvalidArguments as exc:
            return _single("deny", INVALID_ARGUMENTS, str(exc))

        if spec.risk != "read":
            holder = await self._store.claim_turn_slot(p.run_id, p.turn, p.action_id)
            if holder != p.action_id:
                return _single(
                    "deny",
                    ONE_CHANGE_PER_TURN,
                    "only one change-making action is judged per turn; "
                    "propose this again after seeing the result of the first",
                )

        ctx = RuleContext(facts=self._facts, client=config.client, now=now, store=self._store)
        verdicts: list[RuleVerdict] = []
        for rule in build_rules(config.policy):
            if not rule.covers(spec):
                continue
            try:
                verdict = await rule.check(p, args, spec, ctx)
            except Exception as exc:  # noqa: BLE001 - a rule that cannot run denies
                verdict = RuleVerdict(
                    "deny", f"rule could not be checked ({type(exc).__name__})", rule.rule_id
                )
            if verdict is not None:
                verdicts.append(verdict)

        if not verdicts:
            if spec.risk in HIGH_RISK:
                return _single("deny", DEFAULT, f"no rule covers this {spec.risk} action")
            return _single("allow", DEFAULT, f"{spec.risk} action allowed by default")

        strictest = max(STRICTNESS[v.verdict] for v in verdicts)
        chosen = [v for v in verdicts if STRICTNESS[v.verdict] == strictest]
        return _Judgement(
            chosen[0].verdict,
            "; ".join(v.reason for v in chosen),
            [v.rule_id for v in chosen],
            verdicts,
        )

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("the gate's clock must return timezone-aware datetimes")
        return now

    @staticmethod
    def _audit_payload(
        p: ProposedAction,
        digest: str,
        judgement: _Judgement,
        permit: Permit | None,
        approval_id: str | None,
    ) -> dict[str, Any]:
        return {
            "tool": p.tool,
            "risk": p.risk,
            "args": p.args,
            "digest": digest,
            "actor_id": p.actor_id,
            "turn": p.turn,
            "verdict": judgement.verdict,
            "reason": judgement.reason,
            "rule_ids": judgement.rule_ids,
            "rule_verdicts": [
                {"rule_id": v.rule_id, "verdict": v.verdict, "reason": v.reason}
                for v in judgement.rule_verdicts
            ],
            "permit_id": permit.permit_id if permit else None,
            "permit_expires_at": permit.expires_at.isoformat() if permit else None,
            "approval_id": approval_id,
        }
