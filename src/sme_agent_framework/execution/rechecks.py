"""Facts re-checked at the moment of dispatch (D10; Design v3.1 Section 2.5; Impl. Ch. 8).

The gate judged an action on the facts as they were. By the time it runs (minutes later, or hours
later after an approval) a fact may have changed: the customer may have paid. A recheck looks at
the trusted fact again, through the same read-only FactsProvider, and blocks the dispatch if the
action no longer makes sense.

A recheck returns None if the action may go ahead, or a reason it may not. If the facts cannot be
read, it raises and the executor refuses to dispatch (fail closed).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping

from pydantic import BaseModel

from sme_agent_framework.core.interfaces import FactsProvider

Recheck = Callable[[BaseModel, FactsProvider], Awaitable[str | None]]


async def invoice_still_outstanding(args: BaseModel, facts: FactsProvider) -> str | None:
    """A reminder is only sent for an invoice that exists, is open and is not yet paid (E11)."""
    invoice_id = str(getattr(args, "invoice_id"))  # noqa: B009 - checked by the tool's args model
    invoice = await facts.invoice(invoice_id)
    if invoice is None:
        return f"invoice {invoice_id} no longer exists"
    if invoice.status in {"VOIDED", "DRAFT"}:
        return f"invoice {invoice_id} is {invoice.status}"
    if invoice.paid:
        return f"invoice {invoice_id} has been paid"
    return None


PHASE1_RECHECKS: Mapping[str, tuple[Recheck, ...]] = {
    "gmail.send_reminder": (invoice_still_outstanding,),
}
"""Rechecks per canonical tool name for the Phase 1 tools."""
