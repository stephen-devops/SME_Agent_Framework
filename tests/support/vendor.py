"""A fake Gmail whose sent mail outlives the worker process (DBOS GO condition 1).

The Phase 1 fakes keep their world in memory, so a reminder "sent" by a worker that is then
killed would vanish with it, and "never two sends" could not be checked. ``DurableGmail`` wraps
the in-memory fake and records every message it sends in ``fake_gmail_sent`` in Postgres before
returning. That row *is* the vendor's effect: if the worker dies before the insert commits, the
vendor never sent anything; if it dies after, the message is out and stays counted.

Like real Gmail it has no idempotency key: two calls are two rows. ``find_effect`` searches the
table for the action ID marker, as the real adapter will search sent mail (Impl. Ch. 8, 14).

The table is test infrastructure, not a framework store: ``create_sent_mail_table`` puts it in the
test's schema, and the vendor connects as the login role (an outside system has no framework role).
"""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from sme_agent_framework.connectors.fakes.gmail import FakeGmail
from sme_agent_framework.core.models import ToolResult
from sme_agent_framework.persistence.postgres import AsyncConn, PostgresStore

SENDING = frozenset({"reply", "send_reminder"})

_DDL = """
CREATE TABLE {}.fake_gmail_sent (
    seq             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tool            text        NOT NULL,
    idempotency_key text        NOT NULL,
    args            jsonb       NOT NULL,
    result          jsonb       NOT NULL,
    sent_at         timestamptz NOT NULL DEFAULT clock_timestamp()
)
"""


async def create_sent_mail_table(conn: psycopg.AsyncConnection[Any], schema: str) -> None:
    await conn.execute(sql.SQL(_DDL).format(sql.Identifier(schema)))


class SentMailLog(PostgresStore):
    """The vendor's record of sent mail."""

    async def record(
        self, tool: str, idempotency_key: str, args: BaseModel, result: ToolResult
    ) -> None:
        async def fn(conn: AsyncConn) -> None:
            await conn.execute(
                "INSERT INTO fake_gmail_sent (tool, idempotency_key, args, result)"
                " VALUES (%s, %s, %s, %s)",
                (
                    tool,
                    idempotency_key,
                    Jsonb(args.model_dump(mode="json")),
                    Jsonb(result.model_dump(mode="json")),
                ),
            )

        await self._run(fn)

    async def find(self, tool: str, idempotency_key: str) -> ToolResult | None:
        async def fn(conn: AsyncConn) -> ToolResult | None:
            cur = await conn.execute(
                "SELECT result FROM fake_gmail_sent WHERE tool = %s AND idempotency_key = %s"
                " ORDER BY seq LIMIT 1",
                (tool, idempotency_key),
            )
            row = await cur.fetchone()
            return ToolResult.model_validate(row[0]) if row is not None else None

        return await self._run(fn)

    async def sent(self, tool: str) -> list[str]:
        """The action ID marker of every message sent with ``tool``, in order."""

        async def fn(conn: AsyncConn) -> list[str]:
            cur = await conn.execute(
                "SELECT idempotency_key FROM fake_gmail_sent WHERE tool = %s ORDER BY seq",
                (tool,),
            )
            return [row[0] for row in await cur.fetchall()]

        return await self._run(fn)


class DurableGmail:
    """The fake Gmail connector, with its sent mail recorded in Postgres."""

    name = "gmail"

    def __init__(self, inner: FakeGmail, log: SentMailLog):
        self._inner = inner
        self._log = log

    async def invoke(self, action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult:
        result = await self._inner.invoke(action, args, idempotency_key=idempotency_key)
        if action in SENDING and result.status == "ok":
            await self._log.record(f"gmail.{action}", idempotency_key, args, result)
        return result

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None:
        return await self._log.find(f"gmail.{action}", idempotency_key)
