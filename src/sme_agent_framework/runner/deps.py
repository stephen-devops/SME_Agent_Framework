"""Per-run dependencies passed to Pydantic AI as ``deps`` (Impl. Ch. 9, 10; T7).

Built by the runner for one run segment from trusted sources only. The LLM never sees or sets any
of it. ``permits`` is a working cache from the governance hook to the tool wrapper, not an
authority: the executor checks every permit against the store and the actual arguments.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from sme_agent_framework.connectors.catalogue import ToolRegistry, action_id_for
from sme_agent_framework.core.configuration import RunLimits
from sme_agent_framework.core.interfaces import Gate, ToolExecutor
from sme_agent_framework.core.models import GateDecision, RunContextData
from sme_agent_framework.runner.durable import INLINE, Durable


@dataclass(frozen=True)
class ModelPrice:
    """Estimated price of the pinned model, EUR per million tokens (Reconciliation note
    Section 3: ``max_llm_spend_eur`` is an estimate from token usage and versioned prices)."""

    input_eur_per_mtok: Decimal
    output_eur_per_mtok: Decimal
    version: str  # the price table version recorded with the estimate

    def estimate(self, input_tokens: int, output_tokens: int) -> Decimal:
        million = Decimal(1_000_000)
        return (
            Decimal(input_tokens) * self.input_eur_per_mtok
            + Decimal(output_tokens) * self.output_eur_per_mtok
        ) / million


@dataclass
class RunDeps:
    context: RunContextData
    registry: ToolRegistry
    gate: Gate
    executor: ToolExecutor
    limits: RunLimits
    price: ModelPrice
    durable: Durable = INLINE  # records gate decisions and executor calls (T9)
    resumed_action_ids: dict[str, str] = field(default_factory=dict)  # call ID -> action ID
    permits: dict[str, str] = field(default_factory=dict)  # action ID -> permit ID
    decisions: list[tuple[str, GateDecision]] = field(default_factory=list)  # for the summary
    stopped: str | None = None  # why the run limits ended the run, if they did

    def action_id(self, call_id: str) -> str:
        """The action ID for a tool call: the original one for a call resumed after approval."""
        return self.resumed_action_ids.get(call_id) or action_id_for(self.context, call_id)
