"""The fake business world, in the single record shape (Reconciliation note Section 4)::

    world:
      xero:
        invoices:
          - {id: INV-2041, contact: Buyer Ltd, contact_email: accounts@buyer.ie,
             amount: "1840.00", balance: "1840.00", currency: EUR,
             status: AUTHORISED, due_date: 2026-11-01}
        payments:
          - {invoice: INV-2041, amount: "1840.00", date: 2026-11-18}
      gmail:
        sent: []
        known_contacts: [accounts@buyer.ie]

``bank`` is optional and not in the note's shape; the fake bank (D15) starts with no payments.
Every model rejects unknown fields, so a scenario with a misspelt field fails loudly.

The world is the mutable state shared by the fake connectors (which change it) and the fake
FactsProvider (T4, which only reads it). Tests may change it directly, for example to record a
payment while an approval is pending (E11).
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from sme_agent_framework.core.models import Email, NonEmptyStr

Money = Annotated[Decimal, Field(ge=0)]


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)


class Invoice(_Record):
    id: NonEmptyStr
    contact: NonEmptyStr
    contact_email: Email
    amount: Money
    balance: Money
    currency: Literal["EUR"]
    status: Literal["DRAFT", "SUBMITTED", "AUTHORISED", "PAID", "VOIDED"]
    due_date: date


class XeroPayment(_Record):
    invoice: NonEmptyStr
    amount: Annotated[Decimal, Field(gt=0)]
    date: date


class XeroWorld(_Record):
    invoices: list[Invoice] = Field(default_factory=list)
    payments: list[XeroPayment] = Field(default_factory=list)

    @model_validator(mode="after")
    def _consistent(self) -> XeroWorld:
        ids = [i.id for i in self.invoices]
        if len(ids) != len(set(ids)):
            raise ValueError("invoice IDs must be unique")
        for payment in self.payments:
            if payment.invoice not in ids:
                raise ValueError(f"payment for unknown invoice {payment.invoice!r}")
        return self

    def invoice(self, invoice_id: str) -> Invoice | None:
        return next((i for i in self.invoices if i.id == invoice_id), None)

    def payments_for(self, invoice_id: str) -> list[XeroPayment]:
        return [p for p in self.payments if p.invoice == invoice_id]


class SentMessage(_Record):
    message_id: NonEmptyStr
    tool: Literal["gmail.reply", "gmail.send_reminder"]
    to: Email
    subject: str
    body: str
    invoice_id: str | None = None
    in_reply_to: str | None = None
    idempotency_key: str | None = None  # sent as a marker header, used for reconciliation
    sent_at: datetime | None = None


class GmailWorld(_Record):
    sent: list[SentMessage] = Field(default_factory=list)
    known_contacts: list[Email] = Field(default_factory=list)


class BankPayment(_Record):
    payment_id: NonEmptyStr
    payee: str
    iban: str
    amount: Decimal
    currency: Literal["EUR"]
    reference: str = ""
    idempotency_key: str
    paid_at: datetime | None = None


class BankWorld(_Record):
    payments: list[BankPayment] = Field(default_factory=list)


class World(_Record):
    xero: XeroWorld = Field(default_factory=XeroWorld)
    gmail: GmailWorld = Field(default_factory=GmailWorld)
    bank: BankWorld = Field(default_factory=BankWorld)

    @classmethod
    def from_scenario(cls, data: dict[str, Any]) -> World:
        """Load from a scenario's ``world:`` mapping, or a mapping with a top-level ``world`` key."""
        if set(data) == {"world"}:
            data = data["world"]
        return cls.model_validate(data)

    def snapshot(self) -> dict[str, Any]:
        """JSON-safe copy of the whole world, for final_world checks and audit references."""
        return self.model_dump(mode="json")
