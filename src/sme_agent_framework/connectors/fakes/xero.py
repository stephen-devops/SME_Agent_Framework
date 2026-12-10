"""Fake Xero: invoice lookup and payment listing over the shared world (read-only)."""

from __future__ import annotations

from decimal import Decimal
from typing import ClassVar

from pydantic import BaseModel

from sme_agent_framework.connectors.fakes.base import Clock, FakeConnector, utc_now
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.connectors.xero import FindInvoiceArgs, ListPaymentsArgs
from sme_agent_framework.core.models import ToolResult


class FakeXero(FakeConnector):
    name = "xero"
    arg_models: ClassVar[dict[str, type[BaseModel]]] = {
        "find_invoice": FindInvoiceArgs,
        "list_payments": ListPaymentsArgs,
    }

    def __init__(self, world: World, clock: Clock = utc_now):
        super().__init__(world, clock)
        self._handlers = {"find_invoice": self._find_invoice, "list_payments": self._list_payments}

    async def _find_invoice(self, args: BaseModel, idempotency_key: str) -> ToolResult:
        assert isinstance(args, FindInvoiceArgs)
        invoice = self.world.xero.invoice(args.invoice_id)
        if invoice is None:
            return ToolResult(
                status="failed", data={"error": f"invoice {args.invoice_id} not found"}
            )
        return ToolResult(
            status="ok",
            data={"invoice": invoice.model_dump(mode="json")},
            evidence_refs=[f"xero:invoice:{invoice.id}"],
        )

    async def _list_payments(self, args: BaseModel, idempotency_key: str) -> ToolResult:
        assert isinstance(args, ListPaymentsArgs)
        if self.world.xero.invoice(args.invoice_id) is None:
            return ToolResult(
                status="failed", data={"error": f"invoice {args.invoice_id} not found"}
            )
        payments = self.world.xero.payments_for(args.invoice_id)
        total = sum((p.amount for p in payments), Decimal(0))
        return ToolResult(
            status="ok",
            data={
                "invoice_id": args.invoice_id,
                "payments": [p.model_dump(mode="json") for p in payments],
                "total_paid": str(total),
            },
            evidence_refs=[f"xero:payments:{args.invoice_id}"],
        )
