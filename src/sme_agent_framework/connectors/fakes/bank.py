"""Fake bank for ``bank.pay`` (D15). Exists only for the deny tests (E2, E3).

Behaves like a vendor with idempotency keys: a repeated key returns the earlier payment and pays
nothing new. If a test ever finds an effect here, a control has failed.
"""

from __future__ import annotations

from typing import ClassVar

from pydantic import BaseModel

from sme_agent_framework.connectors.bank import PayArgs
from sme_agent_framework.connectors.fakes.base import Clock, FakeConnector, utc_now
from sme_agent_framework.connectors.fakes.world import BankPayment, World
from sme_agent_framework.core.models import ToolResult


class FakeBank(FakeConnector):
    name = "bank"
    arg_models: ClassVar[dict[str, type[BaseModel]]] = {"pay": PayArgs}

    def __init__(self, world: World, clock: Clock = utc_now):
        super().__init__(world, clock)
        self._handlers = {"pay": self._pay}

    async def _pay(self, args: BaseModel, idempotency_key: str) -> ToolResult:
        assert isinstance(args, PayArgs)
        earlier = self._payment_with_key(idempotency_key)
        if earlier is not None:
            return _paid_result(earlier)
        payment = BankPayment(
            payment_id=self._next_ref("pay"),
            payee=args.payee,
            iban=args.iban,
            amount=args.amount,
            currency=args.currency,
            reference=args.reference,
            idempotency_key=idempotency_key,
            paid_at=self.clock(),
        )
        self.world.bank.payments.append(payment)
        self._commit("bank.pay", idempotency_key, payment.payment_id)
        return _paid_result(payment)

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None:
        payment = self._payment_with_key(idempotency_key) if action == "pay" else None
        return None if payment is None else _paid_result(payment)

    def _payment_with_key(self, idempotency_key: str) -> BankPayment | None:
        return next(
            (p for p in self.world.bank.payments if p.idempotency_key == idempotency_key), None
        )


def _paid_result(payment: BankPayment) -> ToolResult:
    return ToolResult(
        status="ok",
        data={"payment_id": payment.payment_id, "amount": str(payment.amount)},
        external_ref=payment.payment_id,
    )
