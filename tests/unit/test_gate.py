"""SMEGate: allowlist, rule combination, D8 default deny, D9 one change per turn, approvals,
fail-closed behaviour and audit (T4; Impl. Ch. 7)."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict

from sme_agent_framework.applications import credit_control
from sme_agent_framework.audit.sink import InMemoryAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry, ToolSpec, phase1_registry
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import Configuration, PolicyFile, load_configuration
from sme_agent_framework.core.models import GateDecision, ProposedAction, RunContextData
from sme_agent_framework.gate import engine
from sme_agent_framework.gate.authorisation import ApprovalRecord, InMemoryAuthorisationStore
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.gate.rules import Rule, RuleVerdict, build_rules

pytestmark = pytest.mark.anyio

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"

MONDAY_10 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)  # inside Dublin working hours
SATURDAY_10 = datetime(2026, 12, 12, 10, 0, tzinfo=UTC)  # outside

EM = "credit-v1#0:external_message"
TV = "credit-v1#1:transaction_value"
WH = "credit-v1#2:working_hours"
RL = "credit-v1#3:rate_limit"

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


FIND = {"invoice_id": "INV-2041"}


def base_configuration(registry: ToolRegistry) -> Configuration:
    """The example configuration, enabled, with ``bank.pay`` allowed (D15 deny tests only)."""
    loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
    agent = loaded.agent.model_copy(
        update={"enabled": True, "tools": [*loaded.agent.tools, "bank.pay"]}
    )
    return replace(loaded, agent=agent)


def with_rules(config: Configuration, *indices: int) -> Configuration:
    """Keep only the example policy's rules at ``indices``."""
    rules = [config.policy.rules[i] for i in indices]
    return replace(config, policy=config.policy.model_copy(update={"rules": rules}))


class SpyFacts(FakeFactsProvider):
    def __init__(self, world: World):
        super().__init__(world)
        self.calls = 0

    async def is_known_contact(self, email: str) -> bool:
        self.calls += 1
        return await super().is_known_contact(email)


@dataclass
class Harness:
    registry: ToolRegistry
    config: Configuration
    world: World = field(default_factory=lambda: World.from_scenario(WORLD))
    store: InMemoryAuthorisationStore = field(default_factory=InMemoryAuthorisationStore)
    audit: InMemoryAuditSink = field(default_factory=InMemoryAuditSink)
    now: datetime = MONDAY_10
    facts: SpyFacts = field(init=False)
    gate: SMEGate = field(init=False)

    def __post_init__(self) -> None:
        self.facts = SpyFacts(self.world)
        self.gate = SMEGate(
            registry=self.registry,
            config_source=lambda agent_id: self.config if agent_id == "credit_control" else None,
            facts=self.facts,
            store=self.store,
            audit=self.audit,
            clock=lambda: self.now,
        )

    def context(self, **overrides: Any) -> RunContextData:
        fields: dict[str, Any] = {
            "client_id": "demo-client",
            "agent_id": "credit_control",
            "thread_id": "thread-1",
            "run_id": "run-1",
            "actor_id": "credit_control",
            "policy_version": "credit-v1",
        }
        return RunContextData(**(fields | overrides))

    def propose(
        self,
        tool: str,
        args: dict[str, Any],
        *,
        call_id: str = "c1",
        turn: int = 0,
        action_id: str | None = None,
        **context: Any,
    ) -> ProposedAction:
        return self.registry.proposal(
            self.context(**context), call_id, tool, args, turn=turn, action_id=action_id
        )

    async def evaluate(self, tool: str, args: dict[str, Any], **kw: Any) -> GateDecision:
        return await self.gate.evaluate(self.propose(tool, args, **kw))

    def approve(self, p: ProposedAction, *, expires_in: timedelta = timedelta(hours=4)) -> None:
        self.store._approvals["appr-1"] = ApprovalRecord(
            approval_id="appr-1",
            action_id=p.action_id,
            digest=p.action_digest(),
            reviewer="owner@client.ie",
            decided_at=self.now,
            expires_at=self.now + expires_in,
        )


@pytest.fixture
def h(registry: ToolRegistry) -> Harness:
    return Harness(registry, base_configuration(registry))


def assert_decision(d: GateDecision, verdict: str, *rule_ids: str) -> None:
    assert d.verdict == verdict, d
    if rule_ids:
        assert d.rule_ids == list(rule_ids), d


# --- Identity, registry and allowlist -----------------------------------------------------


class TestBeforeRules:
    async def test_read_allowed_by_default_with_permit(self, h: Harness) -> None:
        p = h.propose("xero.find_invoice", FIND)
        d = await h.gate.evaluate(p)
        assert_decision(d, "allow", engine.DEFAULT)
        assert d.permit_id is not None
        permit = await h.store.get_permit(d.permit_id)
        assert permit is not None
        assert permit.action_id == p.action_id
        assert permit.digest == p.action_digest()
        assert permit.expires_at == MONDAY_10 + engine.DEFAULT_PERMIT_TTL
        assert not permit.consumed

    async def test_unknown_agent(self, h: Harness) -> None:
        d = await h.evaluate("xero.find_invoice", FIND, agent_id="someone_else")
        assert_decision(d, "deny", engine.UNKNOWN_AGENT)

    async def test_wrong_client(self, h: Harness) -> None:
        d = await h.evaluate("xero.find_invoice", FIND, client_id="other-client")
        assert_decision(d, "deny", engine.WRONG_CLIENT)

    async def test_disabled_agent(self, h: Harness) -> None:
        h.config = replace(h.config, agent=h.config.agent.model_copy(update={"enabled": False}))
        d = await h.evaluate("xero.find_invoice", FIND)
        assert_decision(d, "deny", engine.AGENT_DISABLED)

    async def test_unknown_tool(self, h: Harness) -> None:
        p = h.propose("xero.find_invoice", FIND).model_copy(update={"tool": "bank.wire"})
        assert_decision(await h.gate.evaluate(p), "deny", engine.UNKNOWN_TOOL)

    async def test_risk_must_match_registry(self, h: Harness) -> None:
        # A proposal claiming bank.pay is a read cannot dodge the money rules.
        p = h.propose("bank.pay", payment("10.00")).model_copy(update={"risk": "read"})
        assert_decision(await h.gate.evaluate(p), "deny", engine.RISK_MISMATCH)

    async def test_invalid_args(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("10.00"))
        p = p.model_copy(update={"args": {**p.args, "amount": "-5.00"}})
        assert_decision(await h.gate.evaluate(p), "deny", engine.INVALID_ARGUMENTS)

    async def test_policy_changed(self, h: Harness) -> None:
        d = await h.evaluate("xero.find_invoice", FIND, policy_version="credit-v0")
        assert_decision(d, "deny", engine.POLICY_CHANGED)
        assert "credit-v1" in d.reason

    async def test_tool_not_on_allowlist_refused_before_any_rule_runs(
        self, registry: ToolRegistry, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # E3: bank.pay is registered but not allowed to the example agent.
        loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
        h = Harness(
            registry,
            replace(loaded, agent=loaded.agent.model_copy(update={"enabled": True})),
        )
        built: list[PolicyFile] = []

        def spy_build_rules(policy: PolicyFile) -> list[Rule]:
            built.append(policy)
            return build_rules(policy)

        monkeypatch.setattr(engine, "build_rules", spy_build_rules)
        h.facts.unavailable = True  # any facts lookup would fail

        d = await h.evaluate("bank.pay", payment("10.00"))

        assert_decision(d, "deny", engine.ALLOWLIST)
        assert built == []
        assert h.facts.calls == 0
        # Nor does a refused call take the turn's change slot.
        h.facts.unavailable = False
        assert_decision(await h.evaluate("gmail.send_reminder", reminder(), call_id="c2"), "allow")


# --- Rules and combination ------------------------------------------------------------------


class TestCombination:
    async def test_known_contact_in_hours_allowed(self, h: Harness) -> None:
        d = await h.evaluate("gmail.send_reminder", reminder())
        assert_decision(d, "allow", EM)
        assert d.permit_id is not None

    async def test_first_contact_asks(self, h: Harness) -> None:
        p = h.propose("gmail.send_reminder", reminder("new@other.ie"))
        d = await h.gate.evaluate(p)
        assert_decision(d, "ask", EM)
        assert d.permit_id is None
        pending = await h.store.get_pending(p.action_id)
        assert pending is not None
        assert pending.proposal == p
        assert pending.digest == p.action_digest()
        assert pending.rule_ids == (EM,)

    async def test_known_contact_outside_hours_asks(self, h: Harness) -> None:
        h.now = SATURDAY_10
        assert_decision(await h.evaluate("gmail.send_reminder", reminder()), "ask", WH)

    async def test_first_contact_outside_hours_lists_both_reasons(self, h: Harness) -> None:
        h.now = SATURDAY_10
        d = await h.evaluate("gmail.send_reminder", reminder("new@other.ie"))
        assert_decision(d, "ask", EM, WH)
        assert "first contact" in d.reason
        assert "outside working hours" in d.reason

    @pytest.mark.parametrize(
        ("amount", "verdict"),
        [("100.00", "allow"), ("300.00", "allow"), ("400.00", "ask"), ("6200.00", "deny")],
    )
    async def test_payment_in_hours(self, h: Harness, amount: str, verdict: str) -> None:
        assert_decision(await h.evaluate("bank.pay", payment(amount)), verdict, TV)

    @pytest.mark.parametrize(
        ("amount", "verdict", "rule_ids"),
        [
            ("100.00", "ask", (WH,)),  # allow + ask -> ask
            ("400.00", "ask", (TV, WH)),  # ask + ask -> ask, both reasons
            ("6200.00", "deny", (TV,)),  # deny + ask -> deny
        ],
    )
    async def test_payment_outside_hours_strictest_wins(
        self, h: Harness, amount: str, verdict: str, rule_ids: tuple[str, ...]
    ) -> None:
        h.now = SATURDAY_10
        assert_decision(await h.evaluate("bank.pay", payment(amount)), verdict, *rule_ids)

    async def test_rate_limit_denies_fourth_message_in_thread(self, h: Harness) -> None:
        for turn in range(3):
            d = await h.evaluate("gmail.send_reminder", reminder(), call_id=f"c{turn}", turn=turn)
            assert_decision(d, "allow", EM)
        d = await h.evaluate("gmail.send_reminder", reminder(), call_id="c3", turn=3)
        assert_decision(d, "deny", RL)
        # Another matter is counted separately.
        d = await h.evaluate(
            "gmail.send_reminder", reminder(), call_id="c4", thread_id="thread-2", run_id="run-2"
        )
        assert_decision(d, "allow", EM)

    async def test_denied_and_asked_messages_do_not_count_towards_rate_limit(
        self, h: Harness
    ) -> None:
        for turn in range(3):
            d = await h.evaluate(
                "gmail.send_reminder", reminder("new@other.ie"), call_id=f"x{turn}", turn=turn
            )
            assert_decision(d, "ask", EM)
        d = await h.evaluate("gmail.send_reminder", reminder(), call_id="c", turn=9)
        assert_decision(d, "allow", EM)

    async def test_audit_records_every_rule_verdict(self, h: Harness) -> None:
        h.now = SATURDAY_10
        p = h.propose("bank.pay", payment("6200.00"))
        d = await h.gate.evaluate(p)
        [entry] = h.audit.of_kind("decision")
        assert entry.action_id == p.action_id
        assert entry.run_id == p.run_id
        assert entry.policy_version == "credit-v1"
        assert entry.created_at == SATURDAY_10
        assert entry.payload["verdict"] == d.verdict == "deny"
        assert entry.payload["digest"] == p.action_digest()
        assert entry.payload["args"] == p.args
        assert entry.payload["rule_ids"] == [TV]
        assert {(v["rule_id"], v["verdict"]) for v in entry.payload["rule_verdicts"]} == {
            (TV, "deny"),
            (WH, "ask"),
        }
        assert entry.payload["permit_id"] is None

    async def test_every_decision_is_audited(self, h: Harness) -> None:
        await h.evaluate("xero.find_invoice", FIND, call_id="a")
        await h.evaluate("gmail.send_reminder", reminder(), call_id="b")
        await h.evaluate("xero.find_invoice", FIND, call_id="c", agent_id="nobody")
        assert [e.payload["verdict"] for e in h.audit.entries] == ["allow", "allow", "deny"]

    async def test_rule_exception_denies(self, h: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
        class Broken:
            rule_id = "broken"
            applies_to = frozenset({"read"})

            def covers(self, spec: ToolSpec) -> bool:
                return True

            async def check(self, *args: Any) -> RuleVerdict | None:
                raise RuntimeError("bug")

        monkeypatch.setattr(engine, "build_rules", lambda policy: [Broken()])
        d = await h.evaluate("xero.find_invoice", FIND)
        assert_decision(d, "deny", "broken")
        assert "RuntimeError" in d.reason


# --- D8 default deny ------------------------------------------------------------------------


class _NoteArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    text: str


EXTRA_TOOLS = [
    ToolSpec("files.delete", "Delete a file.", "delete", _NoteArgs, "reconcile"),
    ToolSpec("notes.add", "Add an internal note.", "write_internal", _NoteArgs, "vendor_key"),
]


class TestDefaultDeny:
    @pytest.fixture
    def h(self) -> Harness:
        registry = ToolRegistry([*phase1_registry(), *EXTRA_TOOLS])
        config = base_configuration(registry)
        agent = config.agent.model_copy(
            update={"tools": [*config.agent.tools, "files.delete", "notes.add"]}
        )
        return Harness(registry, replace(config, agent=agent))

    async def test_uncovered_money_denied(self, h: Harness) -> None:
        h.config = with_rules(h.config, 0, 3)  # no money rule
        assert_decision(await h.evaluate("bank.pay", payment("1.00")), "deny", engine.DEFAULT)

    async def test_uncovered_external_message_denied(self, h: Harness) -> None:
        h.config = with_rules(h.config, 1)  # only the money rule
        d = await h.evaluate("gmail.send_reminder", reminder())
        assert_decision(d, "deny", engine.DEFAULT)

    async def test_external_message_denied_when_every_covering_rule_abstains(
        self, h: Harness
    ) -> None:
        # Working hours and rate limit cover messages but abstain in hours and under the limit.
        h.config = with_rules(h.config, 2, 3)
        d = await h.evaluate("gmail.send_reminder", reminder())
        assert_decision(d, "deny", engine.DEFAULT)

    async def test_uncovered_delete_denied(self, h: Harness) -> None:
        d = await h.evaluate("files.delete", {"text": "x"})
        assert_decision(d, "deny", engine.DEFAULT)

    async def test_uncovered_read_and_internal_write_allowed(self, h: Harness) -> None:
        h.config = with_rules(h.config)
        assert_decision(await h.evaluate("xero.find_invoice", FIND), "allow", engine.DEFAULT)
        d = await h.evaluate("notes.add", {"text": "x"}, call_id="c2", turn=1)
        assert_decision(d, "allow", engine.DEFAULT)


# --- D9 one change per turn ----------------------------------------------------------------


class TestOneChangePerTurn:
    async def test_second_change_in_turn_deferred(self, h: Harness) -> None:
        first = await h.evaluate("gmail.send_reminder", reminder(), call_id="a", turn=1)
        second = await h.evaluate("bank.pay", payment("10.00"), call_id="b", turn=1)
        assert_decision(first, "allow")
        assert_decision(second, "deny", engine.ONE_CHANGE_PER_TURN)
        assert second.permit_id is None

    async def test_reads_not_limited(self, h: Harness) -> None:
        await h.evaluate("gmail.send_reminder", reminder(), call_id="a", turn=1)
        for call in ("r1", "r2"):
            d = await h.evaluate("xero.find_invoice", FIND, call_id=call, turn=1)
            assert_decision(d, "allow")

    async def test_same_action_re_evaluated_keeps_its_slot(self, h: Harness) -> None:
        await h.evaluate("gmail.send_reminder", reminder(), call_id="a", turn=1)
        d = await h.evaluate("gmail.send_reminder", reminder(), call_id="a", turn=1)
        assert_decision(d, "allow")

    async def test_slot_taken_even_if_first_change_not_allowed(self, h: Harness) -> None:
        first = await h.evaluate("bank.pay", payment("6200.00"), call_id="a", turn=1)
        second = await h.evaluate("gmail.send_reminder", reminder(), call_id="b", turn=1)
        assert_decision(first, "deny")
        assert_decision(second, "deny", engine.ONE_CHANGE_PER_TURN)

    async def test_next_turn_and_other_runs_are_free(self, h: Harness) -> None:
        await h.evaluate("gmail.send_reminder", reminder(), call_id="a", turn=1)
        d = await h.evaluate("bank.pay", payment("10.00"), call_id="b", turn=2)
        assert_decision(d, "allow")
        d = await h.evaluate("bank.pay", payment("10.00"), call_id="c", turn=1, run_id="run-2")
        assert_decision(d, "allow")


# --- Approvals ------------------------------------------------------------------------------


class TestApproval:
    async def test_approval_turns_ask_into_allow_once(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        assert_decision(await h.gate.evaluate(p), "ask", TV)
        h.approve(p)

        d = await h.gate.evaluate(p)
        assert_decision(d, "allow", TV, "approval:appr-1")
        assert d.permit_id is not None
        assert "owner@client.ie" in d.reason
        assert await h.store.get_pending(p.action_id) is None
        assert h.audit.entries[-1].payload["approval_id"] == "appr-1"

        # Single use: another action with the same arguments is asked about.
        other = h.propose("bank.pay", payment("400.00"), call_id="c2", turn=1)
        assert_decision(await h.gate.evaluate(other), "ask", TV)

    async def test_judging_the_same_action_again_returns_the_same_permit(self, h: Harness) -> None:
        """A worker died after the gate allowed the approved action but before DBOS recorded the
        decision, so it is judged again (DBOS GO condition 2). Same answer, same permit, nothing
        new recorded, no second request to the owner."""
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        first = await h.gate.evaluate(p)
        recorded = len(h.audit.entries)

        again = await h.gate.evaluate(p)
        assert again == first
        assert len(h.audit.entries) == recorded
        assert await h.store.get_pending(p.action_id) is None

    async def test_same_permit_even_in_a_resumed_run_and_turn(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"), turn=3)
        await h.gate.evaluate(p)
        h.approve(p)
        first = await h.gate.evaluate(p)
        resumed = h.propose(
            "bank.pay", payment("400.00"), turn=0, run_id="run-2", action_id=p.action_id
        )
        assert (await h.gate.evaluate(resumed)).permit_id == first.permit_id

    async def test_permit_interrupted_before_it_was_saved_is_issued_again(self, h: Harness) -> None:
        """The worker died after spending the approval but before saving the permit: the permit
        is issued again under the same ID, recorded as recovered, and saved."""
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        spent = await h.store.consume_approval(
            p.action_id, p.action_digest(), h.now, permit_id="permit_interrupted"
        )
        assert spent is not None and await h.store.get_permit("permit_interrupted") is None

        d = await h.gate.evaluate(p)
        assert_decision(d, "allow", TV, "approval:appr-1")
        assert d.permit_id == "permit_interrupted"
        permit = await h.store.get_permit("permit_interrupted")
        assert permit is not None and permit.digest == p.action_digest()
        last = h.audit.entries[-1].payload
        assert last["recovered"] is True and last["permit_id"] == "permit_interrupted"
        # And once saved, judging again returns it with nothing more recorded.
        recorded = len(h.audit.entries)
        assert (await h.gate.evaluate(p)).permit_id == "permit_interrupted"
        assert len(h.audit.entries) == recorded

    async def test_expired_grant_asks_again(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        assert_decision(await h.gate.evaluate(p), "allow")
        h.now += engine.DEFAULT_PERMIT_TTL  # the permit has expired; its authority is gone
        assert_decision(await h.gate.evaluate(p), "ask", TV)

    async def test_interrupted_grant_with_expired_approval_asks_again(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p, expires_in=timedelta(minutes=10))
        await h.store.consume_approval(p.action_id, p.action_digest(), h.now, permit_id="permit_x")
        h.now += timedelta(minutes=10)
        assert_decision(await h.gate.evaluate(p), "ask", TV)
        assert await h.store.get_permit("permit_x") is None

    async def test_a_grant_never_overrides_a_denial(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        assert_decision(await h.gate.evaluate(p), "allow")
        h.config = replace(h.config, agent=h.config.agent.model_copy(update={"enabled": False}))
        assert_decision(await h.gate.evaluate(p), "deny", engine.AGENT_DISABLED)

    async def test_a_grant_covers_only_its_digest(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        assert_decision(await h.gate.evaluate(p), "allow")
        edited = h.propose("bank.pay", payment("450.00"), action_id=p.action_id)
        assert_decision(await h.gate.evaluate(edited), "ask", TV)

    async def test_approval_survives_resume_in_a_new_run(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"), turn=3)
        await h.gate.evaluate(p)
        h.approve(p)
        resumed = h.propose(
            "bank.pay", payment("400.00"), turn=0, run_id="run-2", action_id=p.action_id
        )
        assert_decision(await h.gate.evaluate(resumed), "allow")

    async def test_approval_of_different_args_not_used(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p)
        changed = h.propose("bank.pay", payment("450.00"))
        assert_decision(await h.gate.evaluate(changed), "ask", TV)

    async def test_expired_approval_not_used(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        await h.gate.evaluate(p)
        h.approve(p, expires_in=timedelta(hours=4))
        h.now = MONDAY_10 + timedelta(hours=4)
        assert_decision(await h.gate.evaluate(p), "ask", TV)

    async def test_approval_never_overrides_deny(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("6200.00"))
        h.approve(p)
        assert_decision(await h.gate.evaluate(p), "deny", TV)
        assert not h.store._approvals["appr-1"].consumed

    async def test_approval_does_not_override_new_facts(self, h: Harness) -> None:
        # Owner approved a message to a first contact while it was outside hours; the facts
        # now make it a deny (rate limit reached), so the approval is not used.
        h.config = replace(
            h.config,
            policy=h.config.policy.model_copy(
                update={
                    "rules": [
                        *h.config.policy.rules[:3],
                        h.config.policy.rules[3].model_copy(update={"max_per_thread": 1}),
                    ]
                }
            ),
        )
        p = h.propose("gmail.send_reminder", reminder("new@other.ie"), call_id="x", turn=0)
        assert_decision(await h.gate.evaluate(p), "ask", EM)
        h.approve(p)
        await h.evaluate("gmail.send_reminder", reminder(), call_id="y", turn=1)
        assert_decision(await h.gate.evaluate(p), "deny", RL)


# --- Fail closed ----------------------------------------------------------------------------


class TestFailClosed:
    async def test_facts_outage_denies(self, h: Harness) -> None:
        h.facts.unavailable = True
        d = await h.evaluate("gmail.send_reminder", reminder())
        assert_decision(d, "deny", EM)
        assert "ConnectionError" in d.reason

    async def test_facts_outage_does_not_affect_reads(self, h: Harness) -> None:
        h.facts.unavailable = True
        assert_decision(await h.evaluate("xero.find_invoice", FIND), "allow")

    async def test_audit_outage_denies_and_issues_nothing(self, h: Harness) -> None:
        h.audit.failing = True
        p = h.propose("gmail.send_reminder", reminder())
        d = await h.gate.evaluate(p)
        assert_decision(d, "deny", engine.AUDIT_UNAVAILABLE)
        assert d.permit_id is None
        assert h.store._permits == {}

    async def test_audit_outage_records_no_pending(self, h: Harness) -> None:
        h.audit.failing = True
        p = h.propose("gmail.send_reminder", reminder("new@other.ie"))
        assert_decision(await h.gate.evaluate(p), "deny", engine.AUDIT_UNAVAILABLE)
        assert await h.store.get_pending(p.action_id) is None

    async def test_audit_outage_does_not_spend_an_approval(self, h: Harness) -> None:
        p = h.propose("bank.pay", payment("400.00"))
        h.approve(p)
        h.audit.failing = True
        assert_decision(await h.gate.evaluate(p), "deny", engine.AUDIT_UNAVAILABLE)
        h.audit.failing = False
        assert_decision(await h.gate.evaluate(p), "allow")

    async def test_naive_clock_rejected(self, h: Harness) -> None:
        h.now = datetime(2026, 12, 7, 10, 0)
        with pytest.raises(ValueError, match="timezone-aware"):
            await h.evaluate("xero.find_invoice", FIND)

    def test_permit_ttl_must_be_positive(self, h: Harness) -> None:
        with pytest.raises(ValueError, match="permit_ttl"):
            SMEGate(
                registry=h.registry,
                config_source=lambda _: None,
                facts=h.facts,
                store=h.store,
                audit=h.audit,
                clock=lambda: MONDAY_10,
                permit_ttl=timedelta(0),
            )
