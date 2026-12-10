"""Postgres audit log (T6; Impl. Ch. 15): append-only, hash-chained, written through AuditSink by
the gate and the executor; nothing is dispatched if the decision cannot be recorded."""

from __future__ import annotations

import asyncio
import copy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import errors, sql
from psycopg.conninfo import make_conninfo

from sme_agent_framework.applications import credit_control
from sme_agent_framework.audit.chain import GENESIS
from sme_agent_framework.audit.postgres import PostgresAuditSink, read_entries, verify_chain
from sme_agent_framework.audit.sink import AuditUnavailable
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.fakes import fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import load_configuration
from sme_agent_framework.core.models import AuditEntry, RunContextData
from sme_agent_framework.execution.executor import AUDIT_UNAVAILABLE, GovernedToolExecutor
from sme_agent_framework.execution.idempotency import InMemoryActionLedger
from sme_agent_framework.gate import engine
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.persistence.migrations import apply_migrations

pytestmark = [pytest.mark.integration, pytest.mark.anyio]

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]

NOW = datetime(2026, 12, 7, 10, 0, 0, 123456, tzinfo=UTC)
WRITER = "sme_audit_writer"
READER = "sme_audit_reader"


def entry(n: int = 0, **overrides: Any) -> AuditEntry:
    fields: dict[str, Any] = {
        "kind": "decision",
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "thread_id": "thread-1",
        "run_id": "run-1",
        "action_id": f"run-1:c{n}",
        "policy_version": "credit-v1",
        "payload": {
            "verdict": "allow",
            "n": n,
            "args": {"amount": "1840.00", "to": "café@buyer.ie", "lines": [1, None, True]},
        },
        "created_at": NOW + timedelta(seconds=n),
    }
    return AuditEntry(**(fields | overrides))


async def as_role(conn: AsyncConn, role: str) -> None:
    await conn.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))


@pytest.fixture
async def sink(dsn: str, schema: str) -> Any:
    async with PostgresAuditSink(dsn, schema=schema, role=WRITER) as s:
        yield s


async def append_all(sink: PostgresAuditSink, count: int) -> list[AuditEntry]:
    entries = [entry(n) for n in range(count)]
    for e in entries:
        await sink.append(e)
    return entries


# --- Writing and reading --------------------------------------------------------------------


class TestAppend:
    async def test_entries_round_trip_and_chain(
        self, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        written = await append_all(sink, 3)
        stored = await read_entries(admin)
        assert [s.entry for s in stored] == written
        assert [s.seq for s in stored] == [1, 2, 3]
        assert stored[0].prev_hash == GENESIS
        assert stored[1].prev_hash == stored[0].entry_hash
        assert sink.last_seq == 3
        report = await verify_chain(admin)
        assert report.ok, report.problems
        assert report.head_hash == stored[-1].entry_hash

    async def test_filter_by_thread_and_action(
        self, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        await sink.append(entry(1))
        await sink.append(entry(2, thread_id="thread-2"))
        await sink.append(entry(1, kind="outcome"))
        assert [s.seq for s in await read_entries(admin, thread_id="thread-2")] == [2]
        assert [s.seq for s in await read_entries(admin, action_id="run-1:c1")] == [1, 3]

    async def test_concurrent_writers_keep_one_chain(
        self, dsn: str, schema: str, admin: AsyncConn
    ) -> None:
        async with (
            PostgresAuditSink(dsn, schema=schema, role=WRITER) as a,
            PostgresAuditSink(dsn, schema=schema, role=WRITER) as b,
        ):
            await asyncio.gather(
                *(a.append(entry(n)) for n in range(15)),
                *(b.append(entry(100 + n)) for n in range(15)),
            )
        report = await verify_chain(admin)
        assert report.ok, report.problems
        assert report.entries == report.head_seq == 30

    async def test_empty_log_verifies(self, schema: str, admin: AsyncConn) -> None:
        report = await verify_chain(admin)
        assert report.ok and report.entries == 0


# --- Append-only: privileges and triggers ----------------------------------------------------


class TestAppendOnly:
    @pytest.mark.parametrize(
        "statement",
        [
            "UPDATE audit_entry SET payload = '{}'::jsonb WHERE seq = 1",
            "DELETE FROM audit_entry WHERE seq = 1",
            "TRUNCATE audit_entry",
        ],
    )
    async def test_writer_role_cannot_change_entries(
        self, sink: PostgresAuditSink, admin: AsyncConn, statement: str
    ) -> None:
        await append_all(sink, 1)
        await as_role(admin, WRITER)
        with pytest.raises(errors.InsufficientPrivilege):
            await admin.execute(statement.encode())

    @pytest.mark.parametrize(
        "statement",
        [
            "UPDATE audit_entry SET payload = '{}'::jsonb WHERE seq = 1",
            "DELETE FROM audit_entry WHERE seq = 1",
            "TRUNCATE audit_entry",
        ],
    )
    async def test_even_a_superuser_is_refused_by_the_trigger(
        self, sink: PostgresAuditSink, admin: AsyncConn, statement: str
    ) -> None:
        await append_all(sink, 1)
        with pytest.raises(errors.InsufficientPrivilege, match="append-only"):
            await admin.execute(statement.encode())
        assert len(await read_entries(admin)) == 1

    async def test_reader_role_can_read_but_not_write(
        self, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        await append_all(sink, 2)
        await as_role(admin, READER)
        assert len(await read_entries(admin)) == 2
        with pytest.raises(errors.InsufficientPrivilege):
            await admin.execute("INSERT INTO audit_entry SELECT * FROM audit_entry WHERE seq = 1")

    async def test_public_has_no_access(self, sink: PostgresAuditSink, admin: AsyncConn) -> None:
        cur = await admin.execute("SELECT has_table_privilege('public', 'audit_entry', 'SELECT')")
        assert await cur.fetchone() == (False,)

    @pytest.mark.parametrize(
        ("seq", "prev"),
        [
            (3, "head"),  # skips a sequence number
            (2, "genesis"),  # wrong link
            (1, "genesis"),  # rewrites the start (also a primary key clash)
        ],
    )
    async def test_insert_must_extend_the_head(
        self, sink: PostgresAuditSink, admin: AsyncConn, seq: int, prev: str
    ) -> None:
        await append_all(sink, 1)
        [head] = await read_entries(admin)
        prev_hash = head.entry_hash if prev == "head" else GENESIS
        await as_role(admin, WRITER)
        with pytest.raises((errors.IntegrityConstraintViolation, errors.UniqueViolation)):
            await admin.execute(
                "INSERT INTO audit_entry (seq, prev_hash, entry_hash, kind, client_id, agent_id,"
                " thread_id, run_id, action_id, policy_version, payload, created_at)"
                " VALUES (%s, %s, %s, 'decision', 'c', 'a', 't', 'r', 'x', 'p', '{}', now())",
                (seq, prev_hash, b"\x07" * 32),
            )


# --- Tampering is detected -------------------------------------------------------------------


class TestTamperDetection:
    async def test_altered_row_detected(self, sink: PostgresAuditSink, admin: AsyncConn) -> None:
        await append_all(sink, 3)
        await admin.execute("ALTER TABLE audit_entry DISABLE TRIGGER USER")
        await admin.execute(
            """UPDATE audit_entry SET payload = jsonb_set(payload, '{verdict}', '"deny"')"""
            " WHERE seq = 2"
        )
        report = await verify_chain(admin)
        assert [(p.seq, p.problem.split(":")[0]) for p in report.problems] == [(2, "entry altered")]

    async def test_removed_row_detected(self, sink: PostgresAuditSink, admin: AsyncConn) -> None:
        await append_all(sink, 3)
        await admin.execute("ALTER TABLE audit_entry DISABLE TRIGGER USER")
        await admin.execute("DELETE FROM audit_entry WHERE seq = 2")
        report = await verify_chain(admin)
        assert not report.ok
        assert {p.seq for p in report.problems} == {3}


# --- Failure: no record, no action -----------------------------------------------------------


class TestFailure:
    async def test_unreachable_database_raises_audit_unavailable(
        self, dsn: str, schema: str
    ) -> None:
        bad = make_conninfo(dsn, password="definitely-not-the-password")
        async with PostgresAuditSink(bad, schema=schema) as s:
            with pytest.raises(AuditUnavailable):
                await s.append(entry())

    async def test_missing_table_raises_audit_unavailable(self, dsn: str) -> None:
        async with PostgresAuditSink(dsn, schema="sme_no_such_schema") as s:
            with pytest.raises(AuditUnavailable):
                await s.append(entry())

    async def test_reconnects_after_the_connection_is_killed(
        self, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        await sink.append(entry(1))
        await admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            " WHERE usename = current_user AND pid <> pg_backend_pid()"
            " AND query LIKE '%%audit_entry%%'"
        )
        # The first append on the dead connection fails closed; the next one reconnects.
        try:
            await sink.append(entry(2))
        except AuditUnavailable:
            await sink.append(entry(2))
        report = await verify_chain(admin)
        assert report.ok and report.entries == 2

    async def test_migrations_are_idempotent(self, schema: str, admin: AsyncConn) -> None:
        assert await apply_migrations(admin, schema=schema) == []


# --- Gate and executor write through the Postgres sink ---------------------------------------

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"
WORLD: dict[str, Any] = {
    "xero": {
        "invoices": [
            {
                "id": "INV-2041",
                "contact": "Buyer Ltd",
                "contact_email": "accounts@buyer.ie",
                "amount": "1840.00",
                "balance": "1840.00",
                "currency": "EUR",
                "status": "AUTHORISED",
                "due_date": "2026-11-01",
            }
        ],
        "payments": [],
    },
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}
REMINDER = {
    "invoice_id": "INV-2041",
    "to": "accounts@buyer.ie",
    "subject": "INV-2041",
    "body": "Reminder.",
}


class Stack:
    """Gate and executor sharing one Postgres audit sink, as in T7/T8."""

    def __init__(self, registry: ToolRegistry, sink: PostgresAuditSink):
        loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
        config = replace(loaded, agent=loaded.agent.model_copy(update={"enabled": True}))
        self.world = World.from_scenario(copy.deepcopy(WORLD))
        self.registry = registry
        self.store = InMemoryAuthorisationStore()
        common: dict[str, Any] = {
            "registry": registry,
            "config_source": lambda agent_id: config if agent_id == "credit_control" else None,
            "facts": FakeFactsProvider(self.world),
            "store": self.store,
            "audit": sink,
            "clock": lambda: NOW,
        }
        self.gate = SMEGate(**common)
        self.executor = GovernedToolExecutor(
            **common,
            connectors=fake_connectors(self.world, clock=lambda: NOW),
            ledger=InMemoryActionLedger(),
        )
        self.context = RunContextData(
            client_id="demo-client",
            agent_id="credit_control",
            thread_id="thread-1",
            run_id="run-1",
            actor_id="credit_control",
            policy_version="credit-v1",
        )


class TestGateAndExecutor:
    async def test_decision_dispatch_and_outcome_recorded(
        self, registry: ToolRegistry, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        stack = Stack(registry, sink)
        p = registry.proposal(stack.context, "c1", "gmail.send_reminder", REMINDER, turn=0)
        d = await stack.gate.evaluate(p)
        assert d.verdict == "allow" and d.permit_id
        result = await stack.executor.execute(p, d.permit_id)
        assert result.status == "ok"

        stored = await read_entries(admin, action_id=p.action_id)
        assert [s.entry.kind for s in stored] == ["decision", "dispatch", "outcome"]
        assert stored[0].entry.payload["digest"] == p.action_digest()
        assert stored[2].entry.payload["external_ref"] == result.external_ref
        assert (await verify_chain(admin)).ok

    async def test_denials_are_recorded(
        self, registry: ToolRegistry, sink: PostgresAuditSink, admin: AsyncConn
    ) -> None:
        stack = Stack(registry, sink)
        p = registry.proposal(
            stack.context,
            "c1",
            "bank.pay",
            {
                "payee": "Supplier Ltd",
                "iban": "IE29AIBK93115212345678",
                "amount": "6200.00",
                "currency": "EUR",
                "reference": "",
            },
            turn=0,
        )
        assert (await stack.gate.evaluate(p)).verdict == "deny"
        [stored] = await read_entries(admin, action_id=p.action_id)
        assert stored.entry.payload["rule_ids"] == [engine.ALLOWLIST]

    async def test_gate_denies_when_audit_is_unreachable(
        self, registry: ToolRegistry, dsn: str, schema: str
    ) -> None:
        bad = make_conninfo(dsn, password="definitely-not-the-password")
        async with PostgresAuditSink(bad, schema=schema) as broken:
            stack = Stack(registry, broken)
            p = registry.proposal(stack.context, "c1", "gmail.send_reminder", REMINDER, turn=0)
            d = await stack.gate.evaluate(p)
        assert d.verdict == "deny"
        assert d.rule_ids == [engine.AUDIT_UNAVAILABLE]
        assert d.permit_id is None
        assert stack.world.gmail.sent == []

    async def test_no_dispatch_when_audit_fails_after_the_permit(
        self,
        registry: ToolRegistry,
        sink: PostgresAuditSink,
        admin: AsyncConn,
        schema: str,
    ) -> None:
        stack = Stack(registry, sink)
        p = registry.proposal(stack.context, "c1", "gmail.send_reminder", REMINDER, turn=0)
        d = await stack.gate.evaluate(p)
        assert d.verdict == "allow" and d.permit_id

        # The audit database becomes unwritable between the decision and the dispatch.
        await admin.execute(
            sql.SQL("REVOKE INSERT ON {}.audit_entry FROM {}").format(
                sql.Identifier(schema), sql.Identifier(WRITER)
            )
        )
        try:
            result = await stack.executor.execute(p, d.permit_id)
        finally:
            await admin.execute(
                sql.SQL("GRANT INSERT ON {}.audit_entry TO {}").format(
                    sql.Identifier(schema), sql.Identifier(WRITER)
                )
            )
        assert result.status == "denied"
        assert result.data["code"] == AUDIT_UNAVAILABLE
        assert stack.world.gmail.sent == []
