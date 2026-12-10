"""Xero connector contract: argument schemas and tool specs (Impl. Ch. 6).

Phase 1 uses the fake only (``connectors.fakes.xero``); the real adapter is built in Phase 3.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, StringConstraints

from sme_agent_framework.connectors.catalogue import ToolSpec

InvoiceId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")]


class FindInvoiceArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    invoice_id: InvoiceId


class ListPaymentsArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    invoice_id: InvoiceId


TOOLS = (
    ToolSpec(
        name="xero.find_invoice",
        description="Look up one invoice by its ID: contact, amounts, balance, status and due date.",
        risk="read",
        args_model=FindInvoiceArgs,
        idempotency="not_needed",
    ),
    ToolSpec(
        name="xero.list_payments",
        description="List the payments recorded against one invoice.",
        risk="read",
        args_model=ListPaymentsArgs,
        idempotency="not_needed",
    ),
)
