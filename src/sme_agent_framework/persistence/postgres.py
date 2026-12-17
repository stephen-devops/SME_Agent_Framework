"""Shared Postgres plumbing for the framework's stores (Phase 2, P2-1; Impl. Ch. 13, 14).

Each store owns one autocommit connection, opened on first use and reopened after a failure, so
a database restart heals itself (as ``PostgresAuditSink`` does). Calls on one store are
serialised by a lock; every operation is a single statement or one short transaction, and no
transaction is ever held open across external I/O (Impl. Ch. 8).

Where the login role has more rights than the component needs (the dev server's superuser), pass
``role=`` and the store drops to that role after connecting (``SET ROLE``), so the grants in
``deployment/migrations/0002_runtime_stores.sql`` are what it actually runs with.

Any database failure surfaces as ``StoreUnavailable``. It carries only a message, so it pickles:
DBOS records step exceptions with pickle (T10 Section 4.2), and psycopg's own errors may not.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Any, Self

import psycopg
from psycopg import sql

from sme_agent_framework.persistence.migrations import check_schema_name

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]

# Database roles, one per component (Impl. Ch. 20). Created NOLOGIN by migration 0002; a login
# role is made a member of the one its component needs.
RUNNER_ROLE = "sme_runner"
GATE_ROLE = "sme_gate"
EXECUTOR_ROLE = "sme_executor"
APPROVALS_ROLE = "sme_approvals"


class StoreUnavailable(RuntimeError):
    """A store could not read or write the database. The caller must not act on a guess."""


def connection_options(schema: str | None, statement_timeout_ms: int) -> str:
    options = f"-c statement_timeout={int(statement_timeout_ms)}"
    if schema is not None:
        options += f" -c search_path={check_schema_name(schema)}"
    return options


class PostgresStore:
    """Base class: one lazily opened connection, a lock, and error translation."""

    def __init__(
        self,
        conninfo: str,
        *,
        schema: str | None = None,
        role: str | None = None,
        connect_timeout: int = 5,
        statement_timeout_ms: int = 5000,
        application_name: str | None = None,
    ):
        """``application_name`` shows in ``pg_stat_activity``; it defaults to the class name."""
        self._conninfo = conninfo
        self.application_name = application_name or f"sme-{type(self).__name__}"
        self._options = connection_options(schema, statement_timeout_ms)
        self._role = role
        self._connect_timeout = connect_timeout
        self._conn: AsyncConn | None = None
        self._lock = asyncio.Lock()

    async def _run[T](self, fn: Callable[[AsyncConn], Awaitable[T]]) -> T:
        """Run ``fn`` on the store's connection. Database errors become ``StoreUnavailable``;
        anything else ``fn`` raises (a conflict, a lookup error) passes through unchanged."""
        async with self._lock:
            try:
                conn = await self._connection()
                return await fn(conn)
            except (psycopg.Error, OSError) as exc:
                await self._drop()
                raise StoreUnavailable(f"{type(self).__name__}: {exc}") from exc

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
                application_name=self.application_name,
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
