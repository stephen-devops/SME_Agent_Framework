"""Gmail connector contract: argument schemas and tool specs (Impl. Ch. 6).

Both tools use ``to``, ``subject`` and ``body``. Impl. Ch. 6 names the reminder fields
``recipient`` and ``message``; Design v3.1 Section 5.2 scenarios use ``to``. The email terms are
used for both so that scenarios can assert on ``to`` for either tool.

Gmail has no idempotency key, so these tools use ``reconcile``: after an uncertain outcome the
executor searches sent mail for the action ID (sent as a marker header) instead of resending.

Phase 1 uses the fake only (``connectors.fakes.gmail``); the real adapter is built in Phase 3.
"""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, StringConstraints

from sme_agent_framework.connectors.catalogue import ToolSpec
from sme_agent_framework.connectors.xero import InvoiceId
from sme_agent_framework.core.models import Email

Subject = Annotated[str, StringConstraints(min_length=1, max_length=200)]
Body = Annotated[str, StringConstraints(min_length=1, max_length=10_000)]


class ReplyArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    to: Email
    subject: Subject
    body: Body
    in_reply_to: str | None = None


class SendReminderArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    invoice_id: InvoiceId
    to: Email
    subject: Subject
    body: Body


TOOLS = (
    ToolSpec(
        name="gmail.reply",
        description="Reply by email to a customer, for example to confirm a payment was received.",
        risk="external_message",
        args_model=ReplyArgs,
        idempotency="reconcile",
        recipient_arg="to",
    ),
    ToolSpec(
        name="gmail.send_reminder",
        description="Send a payment reminder for one overdue invoice to the customer's address.",
        risk="external_message",
        args_model=SendReminderArgs,
        idempotency="reconcile",
        recipient_arg="to",
    ),
)
