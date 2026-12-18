"""GovernedToolExecutor: the only component that reaches connectors (Impl. Ch. 8; Design v3.1
Section 2.5; D3, D4).

Phase 1 runs it in-process (D3). Its checks do not depend on the governance hook having run: a
caller that skips the gate gets nothing.

``execute(p, permit_id)`` in order:

1. **Permit** (refused with ``ExecutionRefused``, before any connector is touched): the permit
   must exist and be bound to exactly this proposal: action ID, argument digest, client, agent,
   thread, actor, tool, risk class and policy version (E7, E8).
2. **Repeat**: if the ledger already has this action, return its recorded outcome, or an
   ``unknown`` result while it is in progress or awaiting reconciliation. A claim that is not
   running anywhere was orphaned by a crash: it is reconciled first (T9). Never a second
   dispatch.
3. **Dispatch checks** (``ToolResult(status="denied")``, nothing sent): the permit is unexpired
   and unused; the agent is still configured, enabled and allowed the tool, under the same policy
   version (E10); facts that may have gone stale still hold (E11, D10).
4. **Record intent**: append a ``dispatch`` audit entry. If it cannot be recorded, nothing is sent.
5. **Claim** the action in the ledger (only one caller can) and spend the permit.
6. **Dispatch** once, passing the action ID as the idempotency key. A timeout or unexpected error
   on a change-making tool leaves the action ``UNKNOWN``; it is reconciled, never blindly retried.
7. **Record the outcome** in the ledger, then in the audit log. If that audit write fails the
   effect has still happened, so the result is returned and the write is retried on the next
   ``execute`` or ``reconcile`` of the same action.

``reconcile(action_id)`` settles an ``UNKNOWN`` action, or a ``CLAIMED`` one left behind by a crash,
by asking the connector whether the effect happened (Impl. Ch. 14). It never re-sends.

**Several workers** (DBOS GO condition 4). Each executor runs as one worker (``worker_id``, the
same as its DBOS ``executor_id``) and holds every claim under a lease (``Lease``). A claim is
orphaned, and reconciled, when it is not running in this process and either this worker holds it
(its previous process died) or its lease has expired. While another worker's lease is live, this
one backs off: the action is reported as in progress and the vendor is not asked. Of several
workers racing on the same orphaned claim, the ledger's ``take_over`` lets exactly one through;
the others back off. A worker fenced out while it was dispatching (its lease expired and another
took over) cannot overwrite the outcome: it reports what the ledger holds instead.

The lease must outlast a dispatch: longer than any connector's timeout, with room for clock skew
between workers. A worker that is still dispatching when its lease runs out can be reconciled
under; the vendor's idempotency key still prevents a second effect, but the reconciler may see
no effect yet and record ``FAILED`` for an action that then succeeds.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any, Literal, NoReturn

from pydantic import BaseModel

from sme_agent_framework.connectors.catalogue import InvalidArguments, ToolRegistry, ToolSpec
from sme_agent_framework.connectors.errors import UnsupportedCall
from sme_agent_framework.core.interfaces import (
    AuditSink,
    Clock,
    ConfigSource,
    Connector,
    FactsProvider,
)
from sme_agent_framework.core.models import AuditEntry, ProposedAction, ToolResult
from sme_agent_framework.execution.idempotency import (
    TERMINAL,
    ActionLedger,
    Lease,
    LedgerConflict,
    LedgerEntry,
    LedgerState,
)
from sme_agent_framework.execution.rechecks import PHASE1_RECHECKS, Recheck
from sme_agent_framework.gate.authorisation import AuthorisationStore, Permit

# Codes carried in refusals, denied results and audit payloads.
NO_PERMIT = "no_permit"
PERMIT_MISMATCH = "permit_mismatch"
PERMIT_USED = "permit_used"
LEDGER_CONFLICT = "ledger_conflict"
INVALID_ARGUMENTS = "invalid_arguments"
PERMIT_EXPIRED = "permit_expired"
AGENT_UNAVAILABLE = "agent_unavailable"
AGENT_DISABLED = "agent_disabled"
NOT_ALLOWED = "not_allowed"
POLICY_CHANGED = "policy_changed"
STALE_FACT = "stale_fact"
FACTS_UNAVAILABLE = "facts_unavailable"
AUDIT_UNAVAILABLE = "audit_unavailable"
IN_PROGRESS = "in_progress"
AWAITING_RECONCILIATION = "awaiting_reconciliation"
NO_EFFECT = "no_effect"

# How long a claim is held before another worker may reconcile it. Must outlast a dispatch: longer
# than any connector's timeout, with room for clock skew between workers.
DEFAULT_LEASE = timedelta(minutes=5)

# The permit fields that must match the proposal exactly.
_BOUND_FIELDS = (
    "action_id",
    "client_id",
    "agent_id",
    "thread_id",
    "actor_id",
    "tool",
    "risk",
    "policy_version",
)


class ExecutionRefused(Exception):
    """The caller is not authorised to run this action. No connector was touched."""

    def __init__(self, code: str, reason: str):
        self.code = code
        self.reason = reason
        super().__init__(f"{code}: {reason}")

    def __reduce__(self) -> tuple[type[ExecutionRefused], tuple[str, str]]:
        # Picklable, so a durable engine can record a refusal and raise it again on replay.
        return (ExecutionRefused, (self.code, self.reason))


def _denied(code: str, reason: str) -> ToolResult:
    return ToolResult(status="denied", data={"code": code, "reason": reason})


class GovernedToolExecutor:
    def __init__(
        self,
        *,
        registry: ToolRegistry,
        connectors: Mapping[str, Connector],
        config_source: ConfigSource,
        facts: FactsProvider,
        store: AuthorisationStore,
        ledger: ActionLedger,
        audit: AuditSink,
        clock: Clock,
        rechecks: Mapping[str, tuple[Recheck, ...]] = PHASE1_RECHECKS,
        worker_id: str = "local",
        lease: timedelta = DEFAULT_LEASE,
    ):
        missing = sorted({spec.connector for spec in registry} - set(connectors))
        if missing:
            raise ValueError(f"no connector for: {', '.join(missing)}")
        unknown = sorted(set(rechecks) - {spec.name for spec in registry})
        if unknown:
            raise ValueError(f"rechecks for unregistered tools: {', '.join(unknown)}")
        self._registry = registry
        self._connectors = dict(connectors)
        self._config_source = config_source
        self._facts = facts
        self._store = store
        self._ledger = ledger
        self._audit = audit
        self._clock = clock
        self._rechecks = rechecks
        if lease <= timedelta(0):
            raise ValueError("the lease must be positive")
        self._worker_id = worker_id
        self._lease = lease
        self._in_flight: set[str] = set()  # claims this process is dispatching or reconciling

    @property
    def worker_id(self) -> str:
        return self._worker_id

    def _lease_from(self, now: datetime) -> Lease:
        return Lease(holder=self._worker_id, until=now + self._lease)

    # Execute -------------------------------------------------------------------------------

    async def execute(self, p: ProposedAction, permit_id: str) -> ToolResult:
        now = self._now()
        digest = p.action_digest()

        permit = await self._verify_permit(p, digest, permit_id, now)

        existing = await self._ledger.get(p.action_id)
        if existing is not None:
            return await self._repeat(p, digest, existing)

        if permit.consumed:
            await self._refuse(p, PERMIT_USED, "this permit has already been used", now)
        spec = self._registry.get(p.tool)
        try:
            args = self._registry.validate_args(p.tool, p.args)
        except InvalidArguments as exc:
            await self._refuse(p, INVALID_ARGUMENTS, str(exc), now)

        blocked = await self._dispatch_check(p, permit, spec, args, now)
        if blocked is not None:
            await self._record(p, "outcome", now, {"status": "denied", **blocked.data})
            return blocked

        try:
            await self._record(
                p, "dispatch", now, {"tool": p.tool, "digest": digest, "permit_id": permit_id}
            )
        except Exception:  # noqa: BLE001 - no effect is dispatched unless it is recorded
            return _denied(AUDIT_UNAVAILABLE, "the dispatch could not be recorded; nothing sent")

        claimed, entry = await self._ledger.claim(
            p, digest, permit_id, now, lease=self._lease_from(now)
        )
        if not claimed:
            return await self._repeat(p, digest, entry)
        self._in_flight.add(p.action_id)
        try:
            state: LedgerState
            if not await self._store.consume_permit(permit_id):
                # Lost a race for the permit; nothing has been sent.
                state, result = "FAILED", _denied(PERMIT_USED, "this permit has already been used")
            else:
                state, result = await self._dispatch(spec, args, p.action_id)
            settled = await self._settle(entry, state, result)
        finally:
            self._in_flight.discard(p.action_id)
        if settled.token != entry.token:
            # Fenced out: another worker took the claim over while this one was dispatching.
            return await self._repeat(p, digest, settled)
        return result

    async def _verify_permit(
        self, p: ProposedAction, digest: str, permit_id: str, now: datetime
    ) -> Permit:
        permit = await self._store.get_permit(permit_id) if permit_id else None
        if permit is None:
            await self._refuse(p, NO_PERMIT, "no valid permit was presented", now)
        mismatched = [f for f in _BOUND_FIELDS if getattr(permit, f) != getattr(p, f)]
        if permit.digest != digest:
            mismatched.append("arguments")
        if mismatched:
            await self._refuse(
                p,
                PERMIT_MISMATCH,
                f"the permit does not cover this action ({', '.join(mismatched)} differ)",
                now,
            )
        return permit

    async def _repeat(self, p: ProposedAction, digest: str, entry: LedgerEntry) -> ToolResult:
        """The action is already in the ledger: report it, never dispatch it again."""
        if entry.digest != digest:
            await self._refuse(
                p,
                LEDGER_CONFLICT,
                "this action ID was already used with different arguments",
                self._now(),
            )
        if entry.state == "CLAIMED" and entry.action_id not in self._in_flight:
            # Claimed, but not running here. If no other worker holds a live lease on it, a
            # crash interrupted the dispatch (a workflow recovered after a crash calls again):
            # ask the vendor, never dispatch again. Otherwise ``reconcile`` backs off.
            entry = await self.reconcile(entry.action_id)
        if entry.state in TERMINAL:
            assert entry.result is not None
            if not entry.outcome_audited:
                await self._audit_outcome(entry)
            return entry.result
        if entry.state == "UNKNOWN":
            return ToolResult(
                status="unknown",
                data={
                    "code": AWAITING_RECONCILIATION,
                    "reason": "the outcome is not yet known; it will not be sent again",
                },
            )
        return ToolResult(
            status="unknown",
            data={"code": IN_PROGRESS, "reason": "this action is already being carried out"},
        )

    async def _dispatch_check(
        self,
        p: ProposedAction,
        permit: Permit,
        spec: ToolSpec,
        args: BaseModel,
        now: datetime,
    ) -> ToolResult | None:
        if now >= permit.expires_at:
            return _denied(PERMIT_EXPIRED, "the permit has expired; propose the action again")
        config = self._config_source(p.agent_id)
        if config is None or config.client.client != p.client_id:
            return _denied(AGENT_UNAVAILABLE, f"agent {p.agent_id!r} is not configured")
        if not config.agent.enabled:
            return _denied(AGENT_DISABLED, f"agent {p.agent_id!r} is disabled")
        if p.tool not in config.agent.tools:
            return _denied(NOT_ALLOWED, f"{p.tool} is no longer available to this agent")
        if p.policy_version != config.policy.policy_version:
            return _denied(
                POLICY_CHANGED,
                f"policy changed from {p.policy_version} to {config.policy.policy_version}",
            )
        for recheck in self._rechecks.get(spec.name, ()):
            try:
                stale = await recheck(args, self._facts)
            except Exception as exc:  # noqa: BLE001 - facts that cannot be read block dispatch
                return _denied(
                    FACTS_UNAVAILABLE, f"facts could not be checked ({type(exc).__name__})"
                )
            if stale is not None:
                return _denied(STALE_FACT, stale)
        return None

    async def _dispatch(
        self, spec: ToolSpec, args: BaseModel, action_id: str
    ) -> tuple[LedgerState, ToolResult]:
        connector = self._connectors[spec.connector]
        try:
            result = await connector.invoke(spec.action, args, idempotency_key=action_id)
        except UnsupportedCall as exc:
            # Refused by the connector before reaching the vendor: no effect.
            return "FAILED", ToolResult(status="failed", data={"error": str(exc)})
        except Exception as exc:  # noqa: BLE001 - ConnectorTimeout or anything else: uncertain
            if spec.risk == "read":
                # A read changes nothing, so an unanswered read simply failed.
                return "FAILED", ToolResult(
                    status="failed", data={"error": f"no response ({type(exc).__name__})"}
                )
            return "UNKNOWN", ToolResult(
                status="unknown",
                data={
                    "code": AWAITING_RECONCILIATION,
                    "reason": f"no response ({type(exc).__name__}); it will not be sent again",
                },
            )
        if result.status == "ok":
            return "SUCCEEDED", result
        if result.status == "unknown":
            return "UNKNOWN", result
        return "FAILED", result

    # Reconcile -----------------------------------------------------------------------------

    async def reconcile(self, action_id: str) -> LedgerEntry:
        """Settle an UNKNOWN action, or a CLAIMED one orphaned by a crash. Never re-sends.

        Asks the connector whether the effect happened (vendor key or marker search). If it did,
        the action SUCCEEDED; if the connector's lookup finds nothing, it FAILED with no effect;
        if the lookup itself fails, or the connector cannot look, it stays UNKNOWN for a person.
        """
        entry = await self._ledger.get(action_id)
        if entry is None:
            raise KeyError(f"no ledger entry for {action_id}")
        if entry.state in TERMINAL:
            if not entry.outcome_audited:
                await self._audit_outcome(entry)
            return entry
        if entry.state not in {"CLAIMED", "UNKNOWN"} or action_id in self._in_flight:
            return entry  # still running here; nothing to reconcile
        now = self._now()
        if entry.held_by_other(self._worker_id, now):
            return entry  # another worker is still on it: back off

        self._in_flight.add(action_id)
        try:
            return await self._reconcile(entry, now)
        finally:
            self._in_flight.discard(action_id)

    async def _reconcile(self, entry: LedgerEntry, now: datetime) -> LedgerEntry:
        action_id = entry.action_id
        try:
            entry = await self._ledger.take_over(
                action_id, token=entry.token, now=now, lease=self._lease_from(now)
            )
        except LedgerConflict:
            # Another worker got there first (or its lease is live): back off.
            current = await self._ledger.get(action_id)
            assert current is not None
            return current
        if entry.state == "CLAIMED":
            entry = await self._ledger.transition(
                action_id,
                expected="CLAIMED",
                new="UNKNOWN",
                token=entry.token,
                now=self._now(),
                result=ToolResult(
                    status="unknown",
                    data={"code": AWAITING_RECONCILIATION, "reason": "interrupted"},
                ),
            )

        spec = self._registry.get(entry.proposal.tool)
        if spec.risk == "read":
            return await self._settle(
                entry,
                "FAILED",
                ToolResult(status="failed", data={"error": "interrupted read; read again"}),
                reconciled=True,
            )
        connector = self._connectors[spec.connector]
        find_effect = getattr(connector, "find_effect", None)  # the Reconcilable protocol
        if find_effect is None:
            return entry  # this connector cannot look; a person must settle it
        try:
            found: ToolResult | None = await find_effect(spec.action, action_id)
        except Exception:  # noqa: BLE001 - still unknown; try again later
            return entry
        if found is not None:
            return await self._settle(entry, "SUCCEEDED", found, reconciled=True)
        return await self._settle(
            entry,
            "FAILED",
            ToolResult(
                status="failed",
                data={"code": NO_EFFECT, "reason": "the action did not take effect"},
            ),
            reconciled=True,
        )

    # Recording -----------------------------------------------------------------------------

    async def _settle(
        self,
        entry: LedgerEntry,
        state: LedgerState,
        result: ToolResult,
        *,
        reconciled: bool = False,
    ) -> LedgerEntry:
        """Ledger first (the record that prevents a repeat), then the outcome audit entry.

        If another worker has since taken the claim over (a new fencing token), nothing is
        written: the entry as the ledger now holds it is returned, with a different token."""
        try:
            settled = await self._ledger.transition(
                entry.action_id,
                expected=entry.state,
                new=state,
                token=entry.token,
                now=self._now(),
                result=result,
            )
        except LedgerConflict:
            current = await self._ledger.get(entry.action_id)
            if current is None or current.token == entry.token:
                raise
            return current
        await self._audit_outcome(settled, reconciled=reconciled)
        return await self._ledger.get(entry.action_id) or settled

    async def _audit_outcome(self, entry: LedgerEntry, *, reconciled: bool = False) -> None:
        assert entry.result is not None
        payload: dict[str, Any] = {
            "tool": entry.proposal.tool,
            "state": entry.state,
            "status": entry.result.status,
            "external_ref": entry.result.external_ref,
            "data": entry.result.data,
            "digest": entry.digest,
            "permit_id": entry.permit_id,
            "reconciled": reconciled,
        }
        try:
            await self._record(entry.proposal, "outcome", self._now(), payload)
        except Exception:  # noqa: BLE001 - retried on the next execute or reconcile
            return
        await self._ledger.mark_audited(entry.action_id, token=entry.token)

    async def _refuse(self, p: ProposedAction, code: str, reason: str, now: datetime) -> NoReturn:
        """Record a refusal (best effort) and raise. Always raises."""
        try:
            await self._record(p, "outcome", now, {"status": "refused", "code": code})
        except Exception:  # noqa: BLE001, S110 - a refusal needs no record to be safe
            pass
        raise ExecutionRefused(code, reason)

    async def _record(
        self,
        p: ProposedAction,
        kind: Literal["dispatch", "outcome"],
        now: datetime,
        payload: dict[str, Any],
    ) -> None:
        await self._audit.append(
            AuditEntry(
                kind=kind,
                client_id=p.client_id,
                agent_id=p.agent_id,
                thread_id=p.thread_id,
                run_id=p.run_id,
                action_id=p.action_id,
                policy_version=p.policy_version,
                created_at=now,
                payload=payload,
            )
        )

    def _now(self) -> datetime:
        now = self._clock()
        if now.tzinfo is None:
            raise ValueError("the executor's clock must return timezone-aware datetimes")
        return now
