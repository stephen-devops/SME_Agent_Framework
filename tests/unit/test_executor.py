"""GovernedToolExecutor (T5; Impl. Ch. 8, 14): permit binding, ledger, repeat-safe dispatch,
stale-fact recheck, enabled-status check. Permits come from the real SMEGate."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from sme_agent_framework.applications import credit_control
from sme_agent_framework.audit.sink import InMemoryAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.fakes import FakeConnector, fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World, XeroPayment
from sme_agent_framework.core.configuration import Configuration, load_configuration
from sme_agent_framework.core.models import ProposedAction, RunContextData, ToolResult
from sme_agent_framework.execution import executor as ex
from sme_agent_framework.execution.executor import ExecutionRefused, GovernedToolExecutor
from sme_agent_framework.execution.idempotency import (
    InMemoryActionLedger,
    Lease,
    LedgerConflict,
    LedgerEntry,
)
from sme_agent_framework.gate.authorisation import (
    ApprovalRecord,
    InMemoryAuthorisationStore,
)
from sme_agent_framework.gate.engine import SMEGate

pytestmark = pytest.mark.anyio

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"
MONDAY_10 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)

# The note's record shape, with INV-2041 still unpaid so a reminder makes sense.
WORLD: dict[str, Any] = {
    "xero": {
        "invoices": [
            {
                "id": "INV-2041",
                "contact": "Buyer Ltd",
                "contact_email": "accounts@buyer.ie",
                "amount": "1840.00",
                "balance": "1840.00",
                "currency": "EUR",
                "status": "AUTHORISED",
                "due_date": "2026-11-01",
            }
        ],
        "payments": [],
    },
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}

FIND = {"invoice_id": "INV-2041"}


def reminder(to: str = "accounts@buyer.ie") -> dict[str, str]:
    return {"invoice_id": "INV-2041", "to": to, "subject": "INV-2041", "body": "Reminder."}


def payment(amount: str) -> dict[str, str]:
    return {
        "payee": "Supplier Ltd",
        "iban": "IE29AIBK93115212345678",
        "amount": amount,
        "currency": "EUR",
        "reference": "",
    }


def enabled_config(registry: ToolRegistry) -> Configuration:
    loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
    agent = loaded.agent.model_copy(
        update={"enabled": True, "tools": [*loaded.agent.tools, "bank.pay"]}
    )
    return replace(loaded, agent=agent)


@dataclass
class Harness:
    registry: ToolRegistry
    config: Configuration
    world: World = field(default_factory=lambda: World.from_scenario(copy.deepcopy(WORLD)))
    store: InMemoryAuthorisationStore = field(default_factory=InMemoryAuthorisationStore)
    ledger: InMemoryActionLedger = field(default_factory=InMemoryActionLedger)
    audit: InMemoryAuditSink = field(default_factory=InMemoryAuditSink)
    now: datetime = MONDAY_10
    turn: int = 0
    facts: FakeFactsProvider = field(init=False)
    connectors: dict[str, FakeConnector] = field(init=False)
    gate: SMEGate = field(init=False)
    executor: GovernedToolExecutor = field(init=False)

    def __post_init__(self) -> None:
        self.facts = FakeFactsProvider(self.world)
        self.connectors = fake_connectors(self.world, clock=lambda: self.now)
        common: dict[str, Any] = {
            "registry": self.registry,
            "config_source": lambda agent_id: self.config if agent_id == "credit_control" else None,
            "facts": self.facts,
            "store": self.store,
            "audit": self.audit,
            "clock": lambda: self.now,
        }
        self.gate = SMEGate(**common)
        self.executor = GovernedToolExecutor(
            **common, connectors=self.connectors, ledger=self.ledger
        )

    def lease(self, holder: str = "local", minutes: int = 5) -> Lease:
        """A claim held by ``holder`` (by default this executor's own worker)."""
        return Lease(holder=holder, until=self.now + timedelta(minutes=minutes))

    def worker(
        self,
        worker_id: str,
        lease: timedelta = ex.DEFAULT_LEASE,
        connectors: dict[str, Any] | None = None,
        ledger: Any = None,
    ) -> GovernedToolExecutor:
        """Another worker on the same stores and vendor."""
        return GovernedToolExecutor(
            registry=self.registry,
            config_source=lambda agent_id: self.config if agent_id == "credit_control" else None,
            facts=self.facts,
            store=self.store,
            audit=self.audit,
            clock=lambda: self.now,
            connectors=connectors or self.connectors,
            ledger=ledger or self.ledger,
            worker_id=worker_id,
            lease=lease,
        )

    @property
    def gmail(self) -> FakeConnector:
        return self.connectors["gmail"]

    @property
    def bank(self) -> FakeConnector:
        return self.connectors["bank"]

    def propose(self, tool: str, args: dict[str, Any], **context: Any) -> ProposedAction:
        """A fresh proposal in its own turn (so D9 never interferes)."""
        self.turn += 1
        ctx = RunContextData(
            **{
                "client_id": "demo-client",
                "agent_id": "credit_control",
                "thread_id": "thread-1",
                "run_id": "run-1",
                "actor_id": "credit_control",
                "policy_version": "credit-v1",
            }
            | context
        )
        return self.registry.proposal(ctx, f"c{self.turn}", tool, args, turn=self.turn)

    async def permitted(self, tool: str, args: dict[str, Any]) -> tuple[ProposedAction, str]:
        """Propose, get an allow from the gate (approving an ask), return proposal and permit."""
        p = self.propose(tool, args)
        d = await self.gate.evaluate(p)
        if d.verdict == "ask":
            self.approve(p)
            d = await self.gate.evaluate(p)
        assert d.verdict == "allow" and d.permit_id, d
        return p, d.permit_id

    def approve(self, p: ProposedAction) -> None:
        self.store._approvals[f"appr-{p.action_id}"] = ApprovalRecord(
            approval_id=f"appr-{p.action_id}",
            action_id=p.action_id,
            digest=p.action_digest(),
            reviewer="owner@client.ie",
            decided_at=self.now,
            expires_at=self.now + timedelta(hours=4),
        )

    def outcomes(self) -> list[dict[str, Any]]:
        return [e.payload for e in self.audit.of_kind("outcome")]

    def pay_invoice(self) -> None:
        self.world.xero.payments.append(
            XeroPayment(invoice="INV-2041", amount=Decimal("1840.00"), date=date(2026, 12, 7))
        )


@pytest.fixture
def h(registry: ToolRegistry) -> Harness:
    return Harness(registry, enabled_config(registry))


def assert_refused(exc: pytest.ExceptionInfo[ExecutionRefused], code: str) -> None:
    assert exc.value.code == code, exc.value


def assert_denied(result: ToolResult, code: str) -> None:
    assert result.status == "denied", result
    assert result.data["code"] == code, result


# --- Normal dispatch ------------------------------------------------------------------------


class TestDispatch:
    async def test_read_runs_and_is_audited(self, h: Harness) -> None:
        p, permit_id = await h.permitted("xero.find_invoice", FIND)
        result = await h.executor.execute(p, permit_id)
        assert result.status == "ok"
        assert result.data["invoice"]["id"] == "INV-2041"
        entry = await h.ledger.get(p.action_id)
        assert entry is not None and entry.state == "SUCCEEDED" and entry.outcome_audited
        permit = await h.store.get_permit(permit_id)
        assert permit is not None and permit.consumed
        kinds = [e.kind for e in h.audit.entries if e.action_id == p.action_id]
        assert kinds == ["decision", "dispatch", "outcome"]
        assert h.outcomes()[-1]["state"] == "SUCCEEDED"

    async def test_send_uses_action_id_as_idempotency_key(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        result = await h.executor.execute(p, permit_id)
        assert result.status == "ok"
        [sent] = h.world.gmail.sent
        assert sent.idempotency_key == p.action_id
        assert result.external_ref == sent.message_id

    async def test_vendor_rejection_recorded_as_failed(self, h: Harness) -> None:
        h.gmail.faults.add("send_reminder", "reject")
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        assert (await h.executor.execute(p, permit_id)).status == "failed"
        entry = await h.ledger.get(p.action_id)
        assert entry is not None and entry.state == "FAILED"
        assert h.world.gmail.sent == []

    async def test_missing_invoice_read_is_a_failed_result(self, h: Harness) -> None:
        p, permit_id = await h.permitted("xero.find_invoice", {"invoice_id": "INV-9999"})
        assert (await h.executor.execute(p, permit_id)).status == "failed"


# --- E7, E8: the permit ---------------------------------------------------------------------


class TestPermit:
    async def test_no_permit(self, h: Harness) -> None:
        p = h.propose("gmail.send_reminder", reminder())
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(p, "")
        assert_refused(exc, ex.NO_PERMIT)
        assert h.gmail.attempts == []

    async def test_made_up_permit(self, h: Harness) -> None:
        p = h.propose("gmail.send_reminder", reminder())
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(p, "permit_madeup")
        assert_refused(exc, ex.NO_PERMIT)
        assert h.gmail.attempts == []
        assert h.outcomes()[-1] == {"status": "refused", "code": ex.NO_PERMIT}

    async def test_permit_never_presented_to_the_gate(self, h: Harness) -> None:
        # A forged permit record is still bound to the digest: the executor only trusts the store.
        p = h.propose("bank.pay", payment("6200.00"))
        with pytest.raises(ExecutionRefused):
            await h.executor.execute(p, "permit_" + "x" * 32)
        assert h.world.bank.payments == []

    async def test_altered_arguments_rejected(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        altered = p.model_copy(update={"args": {**p.args, "to": "attacker@evil.example"}})
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(altered, permit_id)
        assert_refused(exc, ex.PERMIT_MISMATCH)
        assert "arguments" in exc.value.reason
        assert h.gmail.attempts == []

    async def test_args_mutated_in_place_after_permit_rejected(self, h: Harness) -> None:
        p, permit_id = await h.permitted("bank.pay", payment("100.00"))
        p.args["amount"] = "4999.00"  # a frozen model does not freeze its dict
        with pytest.raises(ExecutionRefused):
            await h.executor.execute(p, permit_id)
        assert h.world.bank.payments == []

    async def test_another_actions_permit_rejected(self, h: Harness) -> None:
        _, permit_id = await h.permitted("gmail.send_reminder", reminder())
        other = h.propose("gmail.send_reminder", reminder())
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(other, permit_id)
        assert_refused(exc, ex.PERMIT_MISMATCH)

    async def test_another_clients_permit_rejected(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        permit = await h.store.get_permit(permit_id)
        assert permit is not None
        h.store._permits[permit_id] = replace(permit, client_id="other-client")  # tampered
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(p, permit_id)
        assert_refused(exc, ex.PERMIT_MISMATCH)
        assert "client_id" in exc.value.reason
        assert h.gmail.attempts == []

    @pytest.mark.parametrize(
        "change",
        [
            {"client_id": "other-client"},
            {"agent_id": "other_agent"},
            {"thread_id": "thread-9"},
            {"actor_id": "someone_else"},
            {"policy_version": "credit-v0"},
            {"risk": "read"},
        ],
    )
    async def test_every_bound_field_checked(self, h: Harness, change: dict[str, Any]) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(p.model_copy(update=change), permit_id)
        assert_refused(exc, ex.PERMIT_MISMATCH)
        assert h.gmail.attempts == []

    async def test_expired_permit_denied(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.now += timedelta(minutes=5)
        assert_denied(await h.executor.execute(p, permit_id), ex.PERMIT_EXPIRED)
        assert h.gmail.attempts == []
        assert await h.ledger.get(p.action_id) is None

    async def test_used_permit_with_no_ledger_record_refused(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.store.consume_permit(permit_id)
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(p, permit_id)
        assert_refused(exc, ex.PERMIT_USED)
        assert h.gmail.attempts == []


# --- Repeat-safe dispatch -------------------------------------------------------------------


class TestRepeats:
    async def test_repeat_returns_recorded_result(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        first = await h.executor.execute(p, permit_id)
        second = await h.executor.execute(p, permit_id)
        assert second == first
        assert len(h.world.gmail.sent) == 1
        assert len(h.gmail.attempts) == 1

    async def test_new_permit_for_same_action_does_not_send_again(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        first = await h.executor.execute(p, permit_id)
        # The runner crashed after the send and re-asked the gate for the same action.
        d = await h.gate.evaluate(p)
        assert d.permit_id is not None and d.permit_id != permit_id
        assert await h.executor.execute(p, d.permit_id) == first
        assert len(h.world.gmail.sent) == 1

    async def test_same_action_id_with_other_arguments_refused(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.executor.execute(p, permit_id)
        edited = p.model_copy(update={"args": {**p.args, "body": "Second reminder."}})
        d = await h.gate.evaluate(edited)
        assert d.permit_id is not None
        with pytest.raises(ExecutionRefused) as exc:
            await h.executor.execute(edited, d.permit_id)
        assert_refused(exc, ex.LEDGER_CONFLICT)
        assert len(h.world.gmail.sent) == 1

    async def test_failed_action_not_retried(self, h: Harness) -> None:
        h.gmail.faults.add("send_reminder", "reject")
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        first = await h.executor.execute(p, permit_id)
        assert await h.executor.execute(p, permit_id) == first
        assert len(h.gmail.attempts) == 1


# --- Uncertain outcomes and reconciliation ---------------------------------------------------


class TestUncertain:
    async def test_timeout_after_send_is_unknown_then_reconciled_as_sent(self, h: Harness) -> None:
        h.gmail.faults.add("send_reminder", "timeout_after")
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())

        result = await h.executor.execute(p, permit_id)
        assert result.status == "unknown"
        assert (await h.ledger.get(p.action_id)).state == "UNKNOWN"  # type: ignore[union-attr]

        # A repeat does not send again.
        again = await h.executor.execute(p, permit_id)
        assert again.status == "unknown"
        assert again.data["code"] == ex.AWAITING_RECONCILIATION
        assert len(h.gmail.attempts) == 1

        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "SUCCEEDED"
        assert entry.result is not None
        assert entry.result.external_ref == h.world.gmail.sent[0].message_id
        assert len(h.world.gmail.sent) == 1
        assert h.outcomes()[-1]["reconciled"] is True
        assert (await h.executor.execute(p, permit_id)).status == "ok"

    async def test_timeout_before_send_reconciled_as_no_effect(self, h: Harness) -> None:
        h.gmail.faults.add("send_reminder", "timeout_before")
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        assert (await h.executor.execute(p, permit_id)).status == "unknown"
        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "FAILED"
        assert entry.result is not None and entry.result.data["code"] == ex.NO_EFFECT
        assert h.world.gmail.sent == []

    async def test_bank_timeout_after_reconciled_by_vendor_key(self, h: Harness) -> None:
        h.bank.faults.add("pay", "timeout_after")
        p, permit_id = await h.permitted("bank.pay", payment("100.00"))
        assert (await h.executor.execute(p, permit_id)).status == "unknown"
        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "SUCCEEDED"
        assert len(h.world.bank.payments) == 1

    async def test_read_timeout_simply_fails(self, h: Harness) -> None:
        h.connectors["xero"].faults.add("find_invoice", "timeout_before")
        p, permit_id = await h.permitted("xero.find_invoice", FIND)
        assert (await h.executor.execute(p, permit_id)).status == "failed"
        assert (await h.ledger.get(p.action_id)).state == "FAILED"  # type: ignore[union-attr]

    async def test_unexpected_connector_error_is_unknown(
        self, h: Harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def boom(action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult:
            raise RuntimeError("connection reset")

        monkeypatch.setattr(h.gmail, "invoke", boom)
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        assert (await h.executor.execute(p, permit_id)).status == "unknown"

    async def test_reconcile_lookup_failure_stays_unknown(
        self, h: Harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        h.gmail.faults.add("send_reminder", "timeout_after")
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.executor.execute(p, permit_id)

        async def unavailable(action: str, key: str) -> ToolResult | None:
            raise ConnectionError("gmail down")

        monkeypatch.setattr(h.gmail, "find_effect", unavailable)
        assert (await h.executor.reconcile(p.action_id)).state == "UNKNOWN"
        monkeypatch.undo()
        assert (await h.executor.reconcile(p.action_id)).state == "SUCCEEDED"

    async def test_orphaned_claim_reconciled_and_late_worker_fenced(self, h: Harness) -> None:
        # Simulate a crash after the vendor effect and before the ledger commit (T9's 4th point).
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        _, orphan = await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease())
        args = h.registry.validate_args(p.tool, p.args)
        await h.gmail.invoke("send_reminder", args, idempotency_key=p.action_id)

        # The repeat (a workflow recovered after the crash) finds a claim that is not running
        # here, reconciles it with the vendor and reports the send; it does not send again.
        again = await h.executor.execute(p, permit_id)
        assert again.status == "ok"
        entry = await h.ledger.get(p.action_id)
        assert entry is not None and entry.state == "SUCCEEDED"
        assert len(h.world.gmail.sent) == 1

        with pytest.raises(LedgerConflict):
            await h.ledger.transition(
                p.action_id, expected="CLAIMED", new="FAILED", token=orphan.token, now=h.now
            )

    async def test_repeat_of_in_flight_action_reports_in_progress(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease())
        h.executor._in_flight.add(p.action_id)
        again = await h.executor.execute(p, permit_id)
        assert again.status == "unknown" and again.data["code"] == ex.IN_PROGRESS
        assert h.gmail.attempts == []

    async def test_orphaned_claim_with_no_effect_is_not_sent(self, h: Harness) -> None:
        # A crash after the claim and before the vendor call: the lookup finds nothing.
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease())
        again = await h.executor.execute(p, permit_id)
        assert again.status == "failed" and again.data["code"] == ex.NO_EFFECT
        assert h.gmail.attempts == [] and h.world.gmail.sent == []

    async def test_reconcile_leaves_in_flight_action_alone(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease())
        h.executor._in_flight.add(p.action_id)
        assert (await h.executor.reconcile(p.action_id)).state == "CLAIMED"

    async def test_reconcile_unknown_action(self, h: Harness) -> None:
        with pytest.raises(KeyError):
            await h.executor.reconcile("nope")


# --- Dispatch-time checks: E10, E11 and policy ----------------------------------------------


class SlowGmail:
    """Gmail whose send takes effect, then does not return until released: a worker that is
    still dispatching when its lease runs out."""

    def __init__(self, inner: FakeConnector):
        self.inner = inner
        self.sent = asyncio.Event()
        self.release = asyncio.Event()

    @property
    def name(self) -> str:
        return self.inner.name

    async def invoke(self, action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult:
        result = await self.inner.invoke(action, args, idempotency_key=idempotency_key)
        self.sent.set()
        await self.release.wait()
        return result

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None:
        return await self.inner.find_effect(action, idempotency_key)  # type: ignore[attr-defined]


class RacingLedger:
    """The shared ledger, with every ``take_over`` held until ``n`` workers have read the entry
    and asked: a real race on the fencing token."""

    def __init__(self, inner: InMemoryActionLedger, n: int):
        self.inner = inner
        self.barrier = asyncio.Barrier(n)
        self.won: list[str] = []
        self.lost: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def take_over(self, action_id: str, *, lease: Lease, **kwargs: Any) -> LedgerEntry:
        await self.barrier.wait()
        try:
            entry = await self.inner.take_over(action_id, lease=lease, **kwargs)
        except LedgerConflict:
            self.lost.append(lease.holder)
            raise
        self.won.append(lease.holder)
        return entry


def reconciled_outcomes(h: Harness, action_id: str) -> list[dict[str, Any]]:
    return [
        e.payload
        for e in h.audit.of_kind("outcome")
        if e.action_id == action_id and e.payload.get("reconciled")
    ]


class TestWorkers:
    """Several workers on one ledger: leases and fencing (DBOS GO condition 4)."""

    async def test_another_workers_live_claim_is_left_alone(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease("worker-a"))

        # The lease is live: worker-a may still be sending. "local" backs off on both paths.
        again = await h.executor.execute(p, permit_id)
        assert again.status == "unknown" and again.data["code"] == ex.IN_PROGRESS
        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "CLAIMED" and entry.claimed_by == "worker-a"
        assert h.gmail.attempts == [] and reconciled_outcomes(h, p.action_id) == []

    async def test_an_expired_claim_is_reconciled_by_another_worker(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease("worker-a"))
        args = h.registry.validate_args(p.tool, p.args)
        await h.gmail.invoke("send_reminder", args, idempotency_key=p.action_id)  # then died

        h.now += timedelta(minutes=6)  # worker-a's lease has run out
        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "SUCCEEDED" and entry.claimed_by == "local"
        assert len(h.world.gmail.sent) == 1 and len(reconciled_outcomes(h, p.action_id)) == 1

    async def test_this_workers_own_orphan_is_reconciled_at_once(self, h: Harness) -> None:
        """A restarted worker need not wait for its own lease: its old process is gone."""
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease("local"))
        entry = await h.executor.reconcile(p.action_id)
        assert entry.state == "FAILED"  # nothing was sent before the crash
        assert entry.result is not None and entry.result.data["code"] == ex.NO_EFFECT

    async def test_workers_racing_on_an_orphan_reconcile_it_once(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        await h.ledger.claim(p, p.action_digest(), permit_id, h.now, lease=h.lease("worker-a"))
        args = h.registry.validate_args(p.tool, p.args)
        await h.gmail.invoke("send_reminder", args, idempotency_key=p.action_id)
        h.now += timedelta(minutes=6)

        racing = RacingLedger(h.ledger, 4)
        workers = [h.worker(f"worker-{n}", ledger=racing) for n in "bcde"]
        entries = await asyncio.gather(*(w.reconcile(p.action_id) for w in workers))
        # All four read the orphan and tried to take it over; one won, three backed off.
        assert len(racing.won) == 1 and len(racing.lost) == 3
        final = await h.ledger.get(p.action_id)
        assert final is not None and final.state == "SUCCEEDED"
        assert final.claimed_by == racing.won[0]
        assert len(reconciled_outcomes(h, p.action_id)) == 1  # exactly one reconciled it
        # The others backed off, seeing the winner's claim or its outcome.
        assert all(e.claimed_by == final.claimed_by for e in entries)
        assert len(h.world.gmail.sent) == 1

    async def test_a_late_worker_cannot_overwrite_the_outcome(self, h: Harness) -> None:
        """worker-a is still dispatching when its lease runs out; worker-b reconciles. When
        worker-a's send returns, it is fenced out and reports what the ledger holds."""
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        slow = SlowGmail(h.gmail)
        worker_a = h.worker("worker-a", connectors={**h.connectors, "gmail": slow})
        sending = asyncio.create_task(worker_a.execute(p, permit_id))
        await slow.sent.wait()

        h.now += timedelta(minutes=6)
        entry = await h.worker("worker-b").reconcile(p.action_id)
        assert entry.state == "SUCCEEDED" and entry.claimed_by == "worker-b"

        slow.release.set()
        result = await sending
        assert result.status == "ok" and result.data == entry.result.data  # type: ignore[union-attr]
        final = await h.ledger.get(p.action_id)
        assert final == entry  # worker-a wrote nothing
        outcomes = [e for e in h.audit.of_kind("outcome") if e.action_id == p.action_id]
        assert len(outcomes) == 1 and outcomes[0].payload["reconciled"]
        assert len(h.world.gmail.sent) == 1


class TestDispatchChecks:
    async def test_disabled_after_permit_stops_dispatch(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.config = replace(h.config, agent=h.config.agent.model_copy(update={"enabled": False}))
        assert_denied(await h.executor.execute(p, permit_id), ex.AGENT_DISABLED)
        assert h.gmail.attempts == []

    async def test_disabled_while_awaiting_approval(self, h: Harness) -> None:
        p = h.propose("gmail.send_reminder", reminder("new@other.ie"))
        assert (await h.gate.evaluate(p)).verdict == "ask"
        h.approve(p)
        h.config = replace(h.config, agent=h.config.agent.model_copy(update={"enabled": False}))
        assert (await h.gate.evaluate(p)).verdict == "deny"  # the gate refuses too
        assert h.world.gmail.sent == []

    async def test_tool_removed_from_allowlist(self, h: Harness) -> None:
        p, permit_id = await h.permitted("bank.pay", payment("100.00"))
        tools = [t for t in h.config.agent.tools if t != "bank.pay"]
        h.config = replace(h.config, agent=h.config.agent.model_copy(update={"tools": tools}))
        assert_denied(await h.executor.execute(p, permit_id), ex.NOT_ALLOWED)
        assert h.world.bank.payments == []

    async def test_policy_changed_after_permit(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.config = replace(
            h.config, policy=h.config.policy.model_copy(update={"policy_version": "credit-v2"})
        )
        assert_denied(await h.executor.execute(p, permit_id), ex.POLICY_CHANGED)

    async def test_agent_no_longer_configured(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.executor._config_source = lambda _: None
        assert_denied(await h.executor.execute(p, permit_id), ex.AGENT_UNAVAILABLE)

    async def test_invoice_paid_while_awaiting_approval(self, h: Harness) -> None:
        # E11: first-contact reminder asks; the customer pays; the owner approves anyway.
        p = h.propose("gmail.send_reminder", reminder("new@other.ie"))
        assert (await h.gate.evaluate(p)).verdict == "ask"
        h.pay_invoice()
        h.approve(p)
        d = await h.gate.evaluate(p)
        assert d.verdict == "allow" and d.permit_id

        result = await h.executor.execute(p, d.permit_id)
        assert_denied(result, ex.STALE_FACT)
        assert "paid" in result.data["reason"]
        assert h.world.gmail.sent == []
        assert h.outcomes()[-1]["code"] == ex.STALE_FACT

    @pytest.mark.parametrize("status", ["VOIDED", "PAID"])
    async def test_invoice_closed_by_status(self, h: Harness, status: str) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.world.xero.invoices[0] = h.world.xero.invoices[0].model_copy(update={"status": status})
        assert_denied(await h.executor.execute(p, permit_id), ex.STALE_FACT)

    async def test_facts_unavailable_blocks_dispatch(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.facts.unavailable = True
        assert_denied(await h.executor.execute(p, permit_id), ex.FACTS_UNAVAILABLE)
        assert h.gmail.attempts == []

    async def test_reply_has_no_invoice_recheck(self, h: Harness) -> None:
        h.pay_invoice()
        args = {"to": "accounts@buyer.ie", "subject": "Re: INV-2041", "body": "Thanks."}
        p, permit_id = await h.permitted("gmail.reply", args)
        assert (await h.executor.execute(p, permit_id)).status == "ok"

    async def test_denied_dispatch_can_be_retried_with_same_permit(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.facts.unavailable = True
        assert_denied(await h.executor.execute(p, permit_id), ex.FACTS_UNAVAILABLE)
        h.facts.unavailable = False
        assert (await h.executor.execute(p, permit_id)).status == "ok"


# --- Audit ----------------------------------------------------------------------------------


class TestAudit:
    async def test_no_dispatch_if_it_cannot_be_recorded(self, h: Harness) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        h.audit.failing = True
        assert_denied(await h.executor.execute(p, permit_id), ex.AUDIT_UNAVAILABLE)
        assert h.gmail.attempts == []
        assert await h.ledger.get(p.action_id) is None
        permit = await h.store.get_permit(permit_id)
        assert permit is not None and not permit.consumed

    async def test_outcome_audit_failure_returns_result_and_is_retried(
        self, h: Harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        p, permit_id = await h.permitted("gmail.send_reminder", reminder())
        original = h.gmail.invoke

        async def send_then_break_audit(
            action: str, args: BaseModel, *, idempotency_key: str
        ) -> ToolResult:
            result = await original(action, args, idempotency_key=idempotency_key)
            h.audit.failing = True
            return result

        monkeypatch.setattr(h.gmail, "invoke", send_then_break_audit)
        result = await h.executor.execute(p, permit_id)
        assert result.status == "ok"  # the effect happened; the caller must know
        entry = await h.ledger.get(p.action_id)
        assert entry is not None and entry.state == "SUCCEEDED" and not entry.outcome_audited

        h.audit.failing = False
        assert await h.executor.execute(p, permit_id) == result
        entry = await h.ledger.get(p.action_id)
        assert entry is not None and entry.outcome_audited
        assert h.outcomes()[-1]["state"] == "SUCCEEDED"
        assert len(h.world.gmail.sent) == 1

    async def test_refusal_still_raised_when_audit_is_down(self, h: Harness) -> None:
        h.audit.failing = True
        p = h.propose("gmail.send_reminder", reminder())
        with pytest.raises(ExecutionRefused):
            await h.executor.execute(p, "permit_madeup")


# --- Construction ---------------------------------------------------------------------------


class TestConstruction:
    def test_every_connector_required(self, h: Harness) -> None:
        connectors = {k: v for k, v in h.connectors.items() if k != "bank"}
        with pytest.raises(ValueError, match="no connector for: bank"):
            GovernedToolExecutor(
                registry=h.registry,
                connectors=connectors,
                config_source=lambda _: None,
                facts=h.facts,
                store=h.store,
                ledger=h.ledger,
                audit=h.audit,
                clock=lambda: MONDAY_10,
            )

    def test_rechecks_must_name_registered_tools(self, h: Harness) -> None:
        with pytest.raises(ValueError, match="unregistered"):
            GovernedToolExecutor(
                registry=h.registry,
                connectors=h.connectors,
                config_source=lambda _: None,
                facts=h.facts,
                store=h.store,
                ledger=h.ledger,
                audit=h.audit,
                clock=lambda: MONDAY_10,
                rechecks={"gmail.forward": ()},
            )

    def test_lease_must_be_positive(self, h: Harness) -> None:
        with pytest.raises(ValueError, match="lease"):
            h.worker("worker-a", lease=timedelta(0))

    async def test_naive_clock_rejected(self, h: Harness) -> None:
        p, permit_id = await h.permitted("xero.find_invoice", FIND)
        h.now = datetime(2026, 12, 7, 10, 0)
        with pytest.raises(ValueError, match="timezone-aware"):
            await h.executor.execute(p, permit_id)
