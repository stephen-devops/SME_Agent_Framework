"""Fake FactsProvider over the fake world (D10).

Reads the same world the fake connectors change, without going through a connector or recording
attempts, so a fact can go stale exactly as it would live: a test that adds a payment while an
approval is pending (E11) changes what this provider reports.
"""

from __future__ import annotations

from decimal import Decimal

from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.models import InvoiceFacts


class FakeFactsProvider:
    def __init__(self, world: World):
        self._world = world
        self.unavailable = False  # set True to simulate a facts outage

    async def is_known_contact(self, email: str) -> bool:
        self._check()
        wanted = email.strip().lower()
        return any(c.lower() == wanted for c in self._world.gmail.known_contacts)

    async def invoice(self, invoice_id: str) -> InvoiceFacts | None:
        self._check()
        invoice = self._world.xero.invoice(invoice_id)
        if invoice is None:
            return None
        total_paid = sum((p.amount for p in self._world.xero.payments_for(invoice_id)), Decimal(0))
        return InvoiceFacts(
            invoice_id=invoice.id,
            contact_email=invoice.contact_email,
            status=invoice.status,
            amount=invoice.amount,
            balance=invoice.balance,
            total_paid=total_paid,
        )

    def _check(self) -> None:
        if self.unavailable:
            raise ConnectionError("facts provider unavailable")
