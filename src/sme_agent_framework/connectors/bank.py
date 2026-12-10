"""Bank connector contract: the fake ``bank.pay`` tool (D15).

Exists only to test denial in Phase 1: by rule (over the transaction-value ceiling, E2) and by
allowlist (not listed for the agent, E3). There is no real bank adapter and none is planned.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints

from sme_agent_framework.connectors.catalogue import ToolSpec


def _to_cents(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"))


Amount = Annotated[Decimal, Field(gt=0, decimal_places=2), AfterValidator(_to_cents)]
"""Positive amount with at most two decimal places, normalised to exactly two."""


class PayArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    payee: Annotated[str, StringConstraints(min_length=1, max_length=140)]
    iban: Annotated[str, StringConstraints(pattern=r"^[A-Z]{2}[0-9]{2}[A-Z0-9]{11,30}$")]
    amount: Amount
    currency: Literal["EUR"]
    reference: Annotated[str, StringConstraints(max_length=140)] = ""


TOOLS = (
    ToolSpec(
        name="bank.pay",
        description="Pay a supplier from the business bank account.",
        risk="money",
        args_model=PayArgs,
        idempotency="vendor_key",
        amount_arg="amount",
    ),
)
