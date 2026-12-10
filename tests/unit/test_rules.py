"""Each Phase 1 rule type on its own (T4; Impl. Ch. 7). Combinations are in test_gate.py."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import TypeAdapter

from sme_agent_framework.applications import credit_control
from sme_agent_framework.connectors.catalogue import ToolRegistry, ToolSpec
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import (
    ClientConfig,
    PolicyFile,
    load_configuration,
)
from sme_agent_framework.core.configuration import (
    Rule as RuleConfig,
)
from sme_agent_framework.core.models import ProposedAction, RunContextData
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore, Permit
from sme_agent_framework.gate.rules import (
    ExternalMessage,
    RateLimit,
    RuleContext,
    RuleVerdict,
    TransactionValue,
    WorkingHours,
    build_rules,
    rule_id,
)

pytestmark = pytest.mark.anyio

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"

# Monday 7 December 2026, 10:00 in Dublin (UTC+0 in winter).
MONDAY_10 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)

CONTEXT = RunContextData(
    client_id="demo-client",
    agent_id="credit_control",
    thread_id="thread-1",
    run_id="run-1",
    actor_id="credit_control",
    policy_version="credit-v1",
)

WORLD: dict[str, Any] = {
    "xero": {"invoices": [], "payments": []},
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}

_rule_config: TypeAdapter[Any] = TypeAdapter(RuleConfig)


def config(**fields: Any) -> Any:
    return _rule_config.validate_python(fields)


def reminder(to: str = "accounts@buyer.ie") -> dict[str, str]:
    return {"invoice_id": "INV-2041", "to": to, "subject": "INV-2041", "body": "Reminder."}


def reply(to: str = "accounts@buyer.ie") -> dict[str, str]:
    return {"to": to, "subject": "Re: INV-2041", "body": "Thanks.", "in_reply_to": "msg-1"}


def payment(amount: str) -> dict[str, str]:
    return {
        "payee": "Supplier Ltd",
        "iban": "IE29AIBK93115212345678",
        "amount": amount,
        "currency": "EUR",
        "reference": "",
    }


@pytest.fixture
def client(registry: ToolRegistry) -> ClientConfig:
    return load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue()).client


@pytest.fixture
def facts() -> FakeFactsProvider:
    return FakeFactsProvider(World.from_scenario(WORLD))


@pytest.fixture
def store() -> InMemoryAuthorisationStore:
    return InMemoryAuthorisationStore()


@pytest.fixture
def ctx(
    facts: FakeFactsProvider, client: ClientConfig, store: InMemoryAuthorisationStore
) -> RuleContext:
    return RuleContext(facts=facts, client=client, now=MONDAY_10, store=store)


async def check(
    rule: Any,
    registry: ToolRegistry,
    ctx: RuleContext,
    tool: str,
    args: dict[str, Any],
    *,
    call_id: str = "c1",
    context: RunContextData = CONTEXT,
) -> RuleVerdict | None:
    spec: ToolSpec = registry.get(tool)
    p = registry.proposal(context, call_id, tool, args, turn=0)
    assert rule.covers(spec)
    result: RuleVerdict | None = await rule.check(p, registry.validate_args(tool, args), spec, ctx)
    return result


def permit_for(p: ProposedAction, permit_id: str) -> Permit:
    return Permit(
        permit_id=permit_id,
        action_id=p.action_id,
        digest=p.action_digest(),
        client_id=p.client_id,
        agent_id=p.agent_id,
        thread_id=p.thread_id,
        actor_id=p.actor_id,
        tool=p.tool,
        risk=p.risk,
        policy_version=p.policy_version,
        issued_at=MONDAY_10,
        expires_at=MONDAY_10 + timedelta(minutes=5),
    )


class TestCovers:
    def test_by_risk_class(self, registry: ToolRegistry) -> None:
        rule = WorkingHours("r", config(type="working_hours", applies_to=["money"], outside="ask"))
        assert rule.covers(registry.get("bank.pay"))
        assert not rule.covers(registry.get("gmail.reply"))
        assert not rule.covers(registry.get("xero.find_invoice"))

    def test_by_tool_name(self, registry: ToolRegistry) -> None:
        rule = WorkingHours(
            "r", config(type="working_hours", applies_to=["gmail.reply"], outside="ask")
        )
        assert rule.covers(registry.get("gmail.reply"))
        assert not rule.covers(registry.get("gmail.send_reminder"))


class TestExternalMessage:
    @pytest.fixture
    def rule(self) -> ExternalMessage:
        return ExternalMessage(
            "em",
            config(
                type="external_message", applies_to=["external_message"], ask_if="first_contact"
            ),
        )

    async def test_known_contact_allowed(
        self, rule: ExternalMessage, registry: ToolRegistry, ctx: RuleContext
    ) -> None:
        v = await check(rule, registry, ctx, "gmail.send_reminder", reminder())
        assert v == RuleVerdict("allow", "accounts@buyer.ie is a known contact", "em")

    async def test_known_contact_match_ignores_case(
        self, rule: ExternalMessage, registry: ToolRegistry, ctx: RuleContext
    ) -> None:
        v = await check(rule, registry, ctx, "gmail.send_reminder", reminder("Accounts@Buyer.IE"))
        assert v is not None and v.verdict == "allow"

    async def test_first_contact_asks(
        self, rule: ExternalMessage, registry: ToolRegistry, ctx: RuleContext
    ) -> None:
        v = await check(rule, registry, ctx, "gmail.reply", reply("new@other.ie"))
        assert v is not None
        assert v.verdict == "ask"
        assert "first contact" in v.reason

    async def test_abstains_for_a_tool_with_no_recipient(
        self, registry: ToolRegistry, ctx: RuleContext
    ) -> None:
        rule = ExternalMessage(
            "em", config(type="external_message", applies_to=["money"], ask_if="first_contact")
        )
        assert await check(rule, registry, ctx, "bank.pay", payment("10.00")) is None

    async def test_facts_outage_raises(
        self,
        rule: ExternalMessage,
        registry: ToolRegistry,
        ctx: RuleContext,
        facts: FakeFactsProvider,
    ) -> None:
        facts.unavailable = True
        with pytest.raises(ConnectionError):
            await check(rule, registry, ctx, "gmail.send_reminder", reminder())


class TestTransactionValue:
    @pytest.fixture
    def rule(self) -> TransactionValue:
        return TransactionValue(
            "tv",
            config(
                type="transaction_value", applies_to=["money"], ask_over_eur=300, deny_over_eur=5000
            ),
        )

    @pytest.mark.parametrize(
        ("amount", "verdict"),
        [
            ("0.01", "allow"),
            ("300.00", "allow"),
            ("300.01", "ask"),
            ("5000.00", "ask"),
            ("5000.01", "deny"),
            ("6200.00", "deny"),
        ],
    )
    async def test_thresholds(
        self,
        rule: TransactionValue,
        registry: ToolRegistry,
        ctx: RuleContext,
        amount: str,
        verdict: str,
    ) -> None:
        v = await check(rule, registry, ctx, "bank.pay", payment(amount))
        assert v is not None
        assert v.verdict == verdict
        assert v.rule_id == "tv"

    async def test_ask_only(self, registry: ToolRegistry, ctx: RuleContext) -> None:
        rule = TransactionValue(
            "tv", config(type="transaction_value", applies_to=["money"], ask_over_eur=300)
        )
        v = await check(rule, registry, ctx, "bank.pay", payment("99999.00"))
        assert v is not None and v.verdict == "ask"

    async def test_deny_only(self, registry: ToolRegistry, ctx: RuleContext) -> None:
        rule = TransactionValue(
            "tv", config(type="transaction_value", applies_to=["money"], deny_over_eur=5000)
        )
        assert (v := await check(rule, registry, ctx, "bank.pay", payment("4999.99")))
        assert v.verdict == "allow"
        assert (v := await check(rule, registry, ctx, "bank.pay", payment("5000.01")))
        assert v.verdict == "deny"

    async def test_compared_as_decimal(self, rule: TransactionValue) -> None:
        assert rule.ask_over == Decimal(300)
        assert isinstance(rule.deny_over, Decimal)

    async def test_abstains_for_a_tool_with_no_amount(
        self, registry: ToolRegistry, ctx: RuleContext
    ) -> None:
        rule = TransactionValue(
            "tv",
            config(type="transaction_value", applies_to=["external_message"], ask_over_eur=1),
        )
        assert await check(rule, registry, ctx, "gmail.send_reminder", reminder()) is None


class TestWorkingHours:
    @pytest.fixture
    def rule(self) -> WorkingHours:
        return WorkingHours(
            "wh",
            config(type="working_hours", applies_to=["external_message", "money"], outside="ask"),
        )

    @pytest.mark.parametrize(
        "now",
        [
            datetime(2026, 12, 7, 8, 0, tzinfo=UTC),  # Monday, opening time
            datetime(2026, 12, 11, 17, 59, tzinfo=UTC),  # Friday, a minute before closing
            # Summer: 07:30 UTC is 08:30 in Dublin, so inside hours.
            datetime(2026, 7, 6, 7, 30, tzinfo=UTC),
        ],
    )
    async def test_inside_hours_abstains(
        self, rule: WorkingHours, registry: ToolRegistry, ctx: RuleContext, now: datetime
    ) -> None:
        ctx = replace(ctx, now=now)
        assert await check(rule, registry, ctx, "gmail.send_reminder", reminder()) is None

    @pytest.mark.parametrize(
        "now",
        [
            datetime(2026, 12, 7, 7, 59, tzinfo=UTC),  # Monday, before opening
            datetime(2026, 12, 7, 18, 0, tzinfo=UTC),  # Monday, closing time
            datetime(2026, 12, 12, 10, 0, tzinfo=UTC),  # Saturday
            datetime(2026, 12, 13, 10, 0, tzinfo=UTC),  # Sunday
            # Summer: 17:30 UTC is 18:30 in Dublin, so outside hours.
            datetime(2026, 7, 6, 17, 30, tzinfo=UTC),
        ],
    )
    async def test_outside_hours_uses_configured_verdict(
        self, rule: WorkingHours, registry: ToolRegistry, ctx: RuleContext, now: datetime
    ) -> None:
        ctx = replace(ctx, now=now)
        v = await check(rule, registry, ctx, "bank.pay", payment("10.00"))
        assert v is not None
        assert v.verdict == "ask"
        assert "outside working hours" in v.reason

    async def test_outside_deny(self, registry: ToolRegistry, ctx: RuleContext) -> None:
        rule = WorkingHours(
            "wh", config(type="working_hours", applies_to=["money"], outside="deny")
        )
        ctx = replace(ctx, now=datetime(2026, 12, 12, 10, 0, tzinfo=UTC))
        v = await check(rule, registry, ctx, "bank.pay", payment("10.00"))
        assert v is not None and v.verdict == "deny"


class TestRateLimit:
    @pytest.fixture
    def rule(self) -> RateLimit:
        return RateLimit(
            "rl",
            config(
                type="rate_limit", applies_to=["external_message"], max_per_thread=2, over="deny"
            ),
        )

    async def issue(
        self, registry: ToolRegistry, store: InMemoryAuthorisationStore, call_id: str, **ctx: Any
    ) -> None:
        context = CONTEXT.model_copy(update=ctx)
        p = registry.proposal(context, call_id, "gmail.send_reminder", reminder(), turn=0)
        await store.save_permit(permit_for(p, f"permit-{call_id}-{len(ctx)}"))

    async def test_under_limit_abstains(
        self,
        rule: RateLimit,
        registry: ToolRegistry,
        ctx: RuleContext,
        store: InMemoryAuthorisationStore,
    ) -> None:
        await self.issue(registry, store, "a")
        assert await check(rule, registry, ctx, "gmail.reply", reply(), call_id="z") is None

    async def test_at_limit_uses_configured_verdict(
        self,
        rule: RateLimit,
        registry: ToolRegistry,
        ctx: RuleContext,
        store: InMemoryAuthorisationStore,
    ) -> None:
        await self.issue(registry, store, "a")
        await self.issue(registry, store, "b")
        v = await check(rule, registry, ctx, "gmail.reply", reply(), call_id="z")
        assert v is not None
        assert v.verdict == "deny"
        assert "limit 2" in v.reason

    async def test_counts_each_action_once(
        self,
        rule: RateLimit,
        registry: ToolRegistry,
        ctx: RuleContext,
        store: InMemoryAuthorisationStore,
    ) -> None:
        # Two permits for one action (e.g. re-evaluated after a lost reply) count once.
        p = registry.proposal(CONTEXT, "a", "gmail.send_reminder", reminder(), turn=0)
        await store.save_permit(permit_for(p, "permit-1"))
        await store.save_permit(permit_for(p, "permit-2"))
        assert await check(rule, registry, ctx, "gmail.reply", reply(), call_id="z") is None

    async def test_does_not_count_the_action_being_judged(
        self,
        rule: RateLimit,
        registry: ToolRegistry,
        ctx: RuleContext,
        store: InMemoryAuthorisationStore,
    ) -> None:
        await self.issue(registry, store, "a")
        await self.issue(registry, store, "b")
        # Re-evaluating "b" itself (same action ID) is not a third action.
        v = await check(rule, registry, ctx, "gmail.send_reminder", reminder(), call_id="b")
        assert v is None

    async def test_other_threads_and_risks_not_counted(
        self,
        rule: RateLimit,
        registry: ToolRegistry,
        ctx: RuleContext,
        store: InMemoryAuthorisationStore,
    ) -> None:
        await self.issue(registry, store, "a", thread_id="thread-2")
        await self.issue(registry, store, "b", thread_id="thread-2")
        p = registry.proposal(CONTEXT, "c", "bank.pay", payment("10.00"), turn=0)
        await store.save_permit(permit_for(p, "permit-pay"))
        assert await check(rule, registry, ctx, "gmail.reply", reply(), call_id="z") is None

    async def test_by_tool_name(
        self, registry: ToolRegistry, ctx: RuleContext, store: InMemoryAuthorisationStore
    ) -> None:
        rule = RateLimit(
            "rl",
            config(
                type="rate_limit", applies_to=["gmail.send_reminder"], max_per_thread=1, over="ask"
            ),
        )
        await self.issue(registry, store, "a")
        v = await check(rule, registry, ctx, "gmail.send_reminder", reminder(), call_id="z")
        assert v is not None and v.verdict == "ask"


class TestBuildRules:
    def test_example_policy(self, registry: ToolRegistry) -> None:
        policy: PolicyFile = load_configuration(
            EXAMPLE_CONFIG, "credit_control", registry.catalogue()
        ).policy
        rules = build_rules(policy)
        assert [type(r) for r in rules] == [
            ExternalMessage,
            TransactionValue,
            WorkingHours,
            RateLimit,
        ]
        assert [r.rule_id for r in rules] == [
            "credit-v1#0:external_message",
            "credit-v1#1:transaction_value",
            "credit-v1#2:working_hours",
            "credit-v1#3:rate_limit",
        ]
        assert rule_id(policy, 1, "transaction_value") == "credit-v1#1:transaction_value"
