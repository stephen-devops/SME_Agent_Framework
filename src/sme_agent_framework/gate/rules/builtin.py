"""The four rule types in the Phase 1 example policy (Reconciliation note Section 3; T4)."""

from __future__ import annotations

from decimal import Decimal
from typing import cast

from pydantic import BaseModel

from sme_agent_framework.connectors.catalogue import ToolSpec
from sme_agent_framework.core.configuration import (
    ExternalMessageRule,
    PolicyFile,
    RateLimitRule,
    TransactionValueRule,
    WorkingHoursRule,
)
from sme_agent_framework.core.models import ProposedAction
from sme_agent_framework.gate.rules.base import Rule, RuleBase, RuleContext, RuleVerdict


class ExternalMessage(RuleBase):
    """Ask before writing to someone the business has not dealt with; allow known contacts."""

    def __init__(self, rule_id: str, config: ExternalMessageRule):
        super().__init__(rule_id, frozenset(config.applies_to))

    async def check(
        self, p: ProposedAction, args: BaseModel, spec: ToolSpec, ctx: RuleContext
    ) -> RuleVerdict | None:
        if spec.recipient_arg is None:
            return None  # not a message; outside this rule's concern
        recipient = str(getattr(args, spec.recipient_arg))
        if await ctx.facts.is_known_contact(recipient):
            return self.verdict("allow", f"{recipient} is a known contact")
        return self.verdict("ask", f"{recipient} is a first contact")


class TransactionValue(RuleBase):
    """Ask above one amount and deny above a ceiling (amounts in EUR, compared as Decimal)."""

    def __init__(self, rule_id: str, config: TransactionValueRule):
        super().__init__(rule_id, frozenset(config.applies_to))
        self.ask_over = config.ask_over_eur
        self.deny_over = config.deny_over_eur

    async def check(
        self, p: ProposedAction, args: BaseModel, spec: ToolSpec, ctx: RuleContext
    ) -> RuleVerdict | None:
        if spec.amount_arg is None:
            return None  # no amount to judge
        amount = cast(Decimal, getattr(args, spec.amount_arg))
        if self.deny_over is not None and amount > self.deny_over:
            return self.verdict("deny", f"EUR {amount} is above the EUR {self.deny_over} ceiling")
        if self.ask_over is not None and amount > self.ask_over:
            return self.verdict(
                "ask", f"EUR {amount} is above the EUR {self.ask_over} approval limit"
            )
        return self.verdict("allow", f"EUR {amount} is within the limits")


class WorkingHours(RuleBase):
    """Outside the client's working hours, ask or deny. Inside them, abstain."""

    def __init__(self, rule_id: str, config: WorkingHoursRule):
        super().__init__(rule_id, frozenset(config.applies_to))
        self.outside = config.outside

    async def check(
        self, p: ProposedAction, args: BaseModel, spec: ToolSpec, ctx: RuleContext
    ) -> RuleVerdict | None:
        hours = ctx.client.working_hours
        local = ctx.now.astimezone(ctx.client.tz)
        if local.weekday() in hours.days and hours.start <= local.time() < hours.end:
            return None
        return self.verdict(
            self.outside, f"outside working hours ({local:%a %H:%M} {ctx.client.timezone})"
        )


class RateLimit(RuleBase):
    """At most ``max_per_thread`` cleared actions of these kinds per thread; then ask or deny."""

    def __init__(self, rule_id: str, config: RateLimitRule):
        super().__init__(rule_id, frozenset(config.applies_to))
        self.max_per_thread = config.max_per_thread
        self.over = config.over

    async def check(
        self, p: ProposedAction, args: BaseModel, spec: ToolSpec, ctx: RuleContext
    ) -> RuleVerdict | None:
        targets = self.applies_to
        already = await ctx.store.count_permits(
            p.thread_id,
            tools={t for t in targets if "." in t},
            risks={t for t in targets if "." not in t},
            exclude_action_id=p.action_id,
        )
        if already < self.max_per_thread:
            return None
        return self.verdict(
            self.over,
            f"{already} such actions already cleared in this matter (limit {self.max_per_thread})",
        )


def rule_id(policy: PolicyFile, index: int, rule_type: str) -> str:
    """Stable rule identifier for audit entries, e.g. ``credit-v1#1:transaction_value``."""
    return f"{policy.policy_version}#{index}:{rule_type}"


def build_rules(policy: PolicyFile) -> list[Rule]:
    """Turn a validated policy file into rule objects."""
    rules: list[Rule] = []
    for index, config in enumerate(policy.rules):
        rid = rule_id(policy, index, config.type)
        match config:
            case ExternalMessageRule():
                rules.append(ExternalMessage(rid, config))
            case TransactionValueRule():
                rules.append(TransactionValue(rid, config))
            case WorkingHoursRule():
                rules.append(WorkingHours(rid, config))
            case RateLimitRule():
                rules.append(RateLimit(rid, config))
    return rules
