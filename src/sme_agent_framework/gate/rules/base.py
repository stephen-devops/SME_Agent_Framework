"""The Rule interface (Design v3.1 Sections 2.6, 2.13).

A rule is a small function: given the proposed call, its validated arguments, the tool's spec and
the trusted context, it returns a verdict with a reason, or ``None`` to abstain. A rule abstains
on anything outside its concern, so the order of rules never matters; the gate combines verdicts
so that the strictest wins.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from pydantic import BaseModel

from sme_agent_framework.connectors.catalogue import ToolSpec
from sme_agent_framework.core.configuration import ClientConfig
from sme_agent_framework.core.interfaces import FactsProvider
from sme_agent_framework.core.models import ProposedAction, Verdict
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore

STRICTNESS: dict[Verdict, int] = {"allow": 0, "ask": 1, "deny": 2}


@dataclass(frozen=True)
class RuleVerdict:
    verdict: Verdict
    reason: str
    rule_id: str


@dataclass(frozen=True)
class RuleContext:
    """Trusted inputs a rule may read. Never the LLM's account of anything."""

    facts: FactsProvider
    client: ClientConfig
    now: datetime  # timezone-aware
    store: InMemoryAuthorisationStore


class Rule(Protocol):
    rule_id: str
    applies_to: frozenset[str]  # risk classes and/or canonical tool names

    def covers(self, spec: ToolSpec) -> bool: ...

    async def check(
        self, p: ProposedAction, args: BaseModel, spec: ToolSpec, ctx: RuleContext
    ) -> RuleVerdict | None: ...


class RuleBase:
    """Common ``covers`` logic: a rule applies to the risk classes and tools it names."""

    def __init__(self, rule_id: str, applies_to: frozenset[str]):
        self.rule_id = rule_id
        self.applies_to = applies_to

    def covers(self, spec: ToolSpec) -> bool:
        return spec.risk in self.applies_to or spec.name in self.applies_to

    def verdict(self, verdict: Verdict, reason: str) -> RuleVerdict:
        return RuleVerdict(verdict, reason, self.rule_id)
