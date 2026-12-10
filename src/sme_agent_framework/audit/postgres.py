"""Postgres AuditSink: append-only, hash-chained ``audit_entry`` table (T6; Impl. Ch. 15; D16).

Schema: ``deployment/migrations/0001_audit_log.sql``. Each append is one transaction:

1. take a transaction-scoped advisory lock, so appends are serialised per schema and the chain
   cannot fork;
2. read the chain head (highest ``seq`` and its hash);
3. compute ``entry_hash = SHA-256(prev_hash || canonical entry)`` (``audit.chain``);
4. insert. A database trigger refuses any insert that does not extend the head.

If anything fails, ``append`` raises ``AuditUnavailable`` and the caller refuses to act: the gate
denies and the executor does not dispatch. The connection is dropped and reopened on the next
append, so a database restart heals itself.

In production the sink logs in as a role that is a member of ``sme_audit_writer`` (INSERT and
SELECT only). Where the login role has more rights (the Phase 1 dev server's superuser), pass
``role="sme_audit_writer"`` so the sink drops to the writer role after connecting.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from types import TracebackType
from typing import Any, Self

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from sme_agent_framework.audit.chain import (
    GENESIS,
    ChainReport,
    ChainVerifier,
    StoredEntry,
    entry_hash,
)
from sme_agent_framework.audit.sink import AuditUnavailable
from sme_agent_framework.core.models import AuditEntry
from sme_agent_framework.persistence.migrations import check_schema_name

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]

_COLUMNS = (
    "seq, prev_hash, entry_hash, kind, client_id, agent_id, thread_id, run_id, action_id,"
    " policy_version, payload, created_at"
)
_LOCK = "SELECT pg_advisory_xact_lock(hashtext(current_schema() || '.audit_entry'))"
_HEAD = "SELECT seq, entry_hash FROM audit_entry ORDER BY seq DESC LIMIT 1"
_INSERT = (
    "INSERT INTO audit_entry ("
    + _COLUMNS
    + ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"
)


def connection_options(schema: str | None, statement_timeout_ms: int) -> str:
    options = f"-c statement_timeout={int(statement_timeout_ms)}"
    if schema is not None:
        options += f" -c search_path={check_schema_name(schema)}"
    return options


class PostgresAuditSink:
    def __init__(
        self,
        conninfo: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        connect_timeout: int = 5,
        statement_timeout_ms: int = 5000,
    ):
        self._conninfo = conninfo
        self._options = connection_options(schema, statement_timeout_ms)
        self._role = role
        self._connect_timeout = connect_timeout
        self._conn: AsyncConn | None = None
        self._lock = asyncio.Lock()
        self.last_seq: int | None = None

    async def append(self, entry: AuditEntry) -> None:
        async with self._lock:
            try:
                conn = await self._connection()
                async with conn.transaction():
                    await conn.execute(_LOCK)
                    head = await (await conn.execute(_HEAD)).fetchone()
                    seq, prev = (head[0] + 1, bytes(head[1])) if head else (1, GENESIS)
                    digest = entry_hash(prev, seq, entry)
                    await conn.execute(
                        _INSERT,
                        (
                            seq,
                            prev,
                            digest,
                            entry.kind,
                            entry.client_id,
                            entry.agent_id,
                            entry.thread_id,
                            entry.run_id,
                            entry.action_id,
                            entry.policy_version,
                            Jsonb(entry.payload),
                            entry.created_at,
                        ),
                    )
            except (psycopg.Error, OSError) as exc:
                await self._drop()
                raise AuditUnavailable(f"audit entry not recorded: {exc}") from exc
            self.last_seq = seq

    async def close(self) -> None:
        async with self._lock:
            await self._drop()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def _connection(self) -> AsyncConn:
        if self._conn is None or self._conn.closed or self._conn.broken:
            await self._drop()
            conn: AsyncConn = await psycopg.AsyncConnection.connect(
                self._conninfo,
                connect_timeout=self._connect_timeout,
                options=self._options,
                autocommit=True,
            )
            if self._role is not None:
                await conn.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(self._role)))
            self._conn = conn
        return self._conn

    async def _drop(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None and not conn.closed:
            try:
                await conn.close()
            except psycopg.Error:
                pass


# Reading and verifying ---------------------------------------------------------------------


def _stored(row: Sequence[Any]) -> StoredEntry:
    return StoredEntry(
        seq=row[0],
        prev_hash=bytes(row[1]),
        entry_hash=bytes(row[2]),
        entry=AuditEntry(
            kind=row[3],
            client_id=row[4],
            agent_id=row[5],
            thread_id=row[6],
            run_id=row[7],
            action_id=row[8],
            policy_version=row[9],
            payload=row[10],
            created_at=row[11],
        ),
    )


async def iter_entries(
    conn: AsyncConn,
    *,
    thread_id: str | None = None,
    action_id: str | None = None,
    batch_size: int = 500,
) -> AsyncIterator[StoredEntry]:
    """Entries in sequence order, optionally for one thread or one action."""
    where: list[sql.Composable] = []
    params: list[str] = []
    if thread_id is not None:
        where.append(sql.SQL("thread_id = %s"))
        params.append(thread_id)
    if action_id is not None:
        where.append(sql.SQL("action_id = %s"))
        params.append(action_id)
    query = sql.SQL("SELECT {} FROM audit_entry {} ORDER BY seq").format(
        sql.SQL(_COLUMNS),
        sql.SQL("WHERE ") + sql.SQL(" AND ").join(where) if where else sql.SQL(""),
    )
    async with conn.cursor() as cur:
        await cur.execute(query, params)
        while rows := await cur.fetchmany(batch_size):
            for row in rows:
                yield _stored(row)


async def read_entries(
    conn: AsyncConn, *, thread_id: str | None = None, action_id: str | None = None
) -> list[StoredEntry]:
    return [e async for e in iter_entries(conn, thread_id=thread_id, action_id=action_id)]


async def verify_chain(conn: AsyncConn) -> ChainReport:
    """Recompute every hash from the start of the chain and report all problems found."""
    verifier = ChainVerifier()
    async for stored in iter_entries(conn):
        verifier.add(stored)
    return verifier.report
