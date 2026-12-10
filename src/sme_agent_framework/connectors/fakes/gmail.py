"""Fake Gmail: sends replies and reminders into ``world.gmail.sent``.

Like real Gmail it has no idempotency key: calling it twice sends twice. Preventing that is the
executor's job (ledger plus reconciliation). The action ID is kept on each sent message as a
marker header, and ``find_effect`` searches for it, as the real adapter will search sent mail.
"""

from __future__ import annotations

from typing import ClassVar

from pydantic import BaseModel

from sme_agent_framework.connectors.fakes.base import Clock, FakeConnector, utc_now
from sme_agent_framework.connectors.fakes.world import SentMessage, World
from sme_agent_framework.connectors.gmail import ReplyArgs, SendReminderArgs
from sme_agent_framework.core.models import ToolResult


class FakeGmail(FakeConnector):
    name = "gmail"
    arg_models: ClassVar[dict[str, type[BaseModel]]] = {
        "reply": ReplyArgs,
        "send_reminder": SendReminderArgs,
    }

    def __init__(self, world: World, clock: Clock = utc_now):
        super().__init__(world, clock)
        self._handlers = {"reply": self._reply, "send_reminder": self._send_reminder}

    async def _reply(self, args: BaseModel, idempotency_key: str) -> ToolResult:
        assert isinstance(args, ReplyArgs)
        return self._send(
            "gmail.reply",
            args.to,
            args.subject,
            args.body,
            idempotency_key,
            in_reply_to=args.in_reply_to,
        )

    async def _send_reminder(self, args: BaseModel, idempotency_key: str) -> ToolResult:
        assert isinstance(args, SendReminderArgs)
        return self._send(
            "gmail.send_reminder",
            args.to,
            args.subject,
            args.body,
            idempotency_key,
            invoice_id=args.invoice_id,
        )

    def _send(
        self,
        tool: str,
        to: str,
        subject: str,
        body: str,
        idempotency_key: str,
        *,
        invoice_id: str | None = None,
        in_reply_to: str | None = None,
    ) -> ToolResult:
        message = SentMessage(
            message_id=self._next_ref("msg"),
            tool=tool,  # type: ignore[arg-type]
            to=to,
            subject=subject,
            body=body,
            invoice_id=invoice_id,
            in_reply_to=in_reply_to,
            idempotency_key=idempotency_key,
            sent_at=self.clock(),
        )
        self.world.gmail.sent.append(message)
        self._commit(tool, idempotency_key, message.message_id)
        return _sent_result(message)

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None:
        """Reconciliation: the earliest message sent with this marker, or None."""
        tool = f"{self.name}.{action}"
        for message in self.world.gmail.sent:
            if message.tool == tool and message.idempotency_key == idempotency_key:
                return _sent_result(message)
        return None


def _sent_result(message: SentMessage) -> ToolResult:
    return ToolResult(
        status="ok",
        data={"message_id": message.message_id, "to": message.to},
        external_ref=message.message_id,
    )
