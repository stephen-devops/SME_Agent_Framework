"""The runtime stores in Postgres (Phase 2, P2-1; DBOS GO condition 1).

Every behaviour test runs against both backends: the Phase 1 in-memory store and its Postgres
replacement, so the two cannot drift apart. The Postgres runs skip unless ``SME_DATABASE_URL`` is
set. Each test gets a fresh schema with the migrations applied (``conftest.schema``).

``make()`` returns a store over the same data. In memory that is the same object; in Postgres it
is a new instance with its own connection, so the concurrency tests race separate connections, as
separate processes would.
"""

from __future__ import annotations

import asyncio
import pickle
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from sme_agent_framework.core.models import ProposedAction, ToolResult
from sme_agent_framework.execution.idempotency import (
    ActionLedger,
    InMemoryActionLedger,
    Lease,
    LedgerConflict,
    LedgerEntry,
)
from sme_agent_framework.execution.postgres_ledger import PostgresActionLedger
from sme_agent_framework.gate.authorisation import (
    ApprovalRecord,
    AuthorisationStore,
    InMemoryAuthorisationStore,
    PendingProposal,
    Permit,
)
from sme_agent_framework.gate.postgres_authorisation import PostgresAuthorisationStore
from sme_agent_framework.persistence.migrations import apply_migrations
from sme_agent_framework.persistence.postgres import (
    APPROVALS_ROLE,
    EXECUTOR_ROLE,
    GATE_ROLE,
    RUNNER_ROLE,
    PostgresStore,
    StoreUnavailable,
)
from sme_agent_framework.persistence.postgres_state import (
    PostgresThreadStateStore,
    PostgresWorkflowStateStore,
)
from sme_agent_framework.persistence.state import (
    InMemoryThreadStateStore,
    InMemoryWorkflowStateStore,
    PendingCall,
    PendingStep,
    RevisionConflict,
    StepRecord,
    ThreadCheckpoint,
    ThreadStateStore,
    WorkflowCheckpoint,
    WorkflowStateStore,
)
from sme_agent_framework.runner.events import (
    ApprovalEvent,
    Edit,
    EventAlreadyProcessed,
    EventStore,
    InboundEmail,
    InMemoryEventStore,
    StartEvent,
    UnknownEvent,
)
from sme_agent_framework.runner.postgres_events import PostgresEventStore

pytestmark = pytest.mark.anyio

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]

# Microseconds, so a timestamp that lost precision in the database would show.
NOW = datetime(2026, 12, 17, 10, 0, 0, 123456, tzinfo=UTC)
LATER = NOW + timedelta(minutes=5)
MINE = Lease(holder="local", until=NOW + timedelta(minutes=5))
OK = ToolResult(status="ok", data={"message_id": "m-1", "n": 3}, external_ref="msg-0001")


def proposal(action_id: str = "run-1:c1", thread_id: str = "thread-1") -> ProposedAction:
    return ProposedAction(
        client_id="demo-client",
        agent_id="credit_control",
        thread_id=thread_id,
        run_id="run-1",
        turn=2,
        action_id=action_id,
        tool="gmail.send_reminder",
        args={
            "invoice_id": "INV-2041",
            "recipient": "accounts@buyer.ie",
            "message": "Dear café owner, €1,840.00 is overdue.",
            "lines": [1, None, True],
        },
        risk="external_message",
        actor_id="credit_control",
        policy_version="credit-v1",
    )


# --- Backends ---------------------------------------------------------------------------------


@dataclass
class Backend:
    """Builds stores of one kind over shared data."""

    name: str
    dsn: str | None = None
    schema: str | None = None

    def __post_init__(self) -> None:
        self._memory: dict[type, Any] = {}
        self._opened: list[PostgresStore] = []

    def make[S](self, memory: Callable[[], Any], postgres: type[S], role: str | None = None) -> Any:
        if self.name == "memory":
            return self._memory.setdefault(type(memory()), memory())
        assert self.dsn is not None
        store = postgres(self.dsn, schema=self.schema, role=role)  # type: ignore[call-arg]
        self._opened.append(store)  # type: ignore[arg-type]
        return store

    async def close(self) -> None:
        for store in self._opened:
            await store.close()


@pytest.fixture(params=["memory", "postgres"])
def backend_spec(request: pytest.FixtureRequest) -> Backend:
    # Synchronous, so it may request the async ``schema`` fixture only when it is needed.
    if request.param == "memory":
        return Backend("memory")
    request.applymarker(pytest.mark.integration)
    return Backend(
        "postgres", dsn=request.getfixturevalue("dsn"), schema=request.getfixturevalue("schema")
    )


@pytest.fixture
async def backend(backend_spec: Backend) -> AsyncIterator[Backend]:
    try:
        yield backend_spec
    finally:
        await backend_spec.close()


def ledgers(b: Backend) -> Callable[[], ActionLedger]:
    return lambda: b.make(InMemoryActionLedger, PostgresActionLedger)


def auth_stores(b: Backend) -> Callable[[], AuthorisationStore]:
    return lambda: b.make(InMemoryAuthorisationStore, PostgresAuthorisationStore)


def thread_stores(b: Backend) -> Callable[[], ThreadStateStore]:
    return lambda: b.make(InMemoryThreadStateStore, PostgresThreadStateStore)


def workflow_stores(b: Backend) -> Callable[[], WorkflowStateStore]:
    return lambda: b.make(InMemoryWorkflowStateStore, PostgresWorkflowStateStore)


def event_stores(b: Backend) -> Callable[[], EventStore]:
    return lambda: b.make(InMemoryEventStore, PostgresEventStore)


# --- Action ledger ----------------------------------------------------------------------------


class TestLedger:
    async def test_claim_round_trips_and_only_one_wins(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        p = proposal()
        first, entry = await ledger.claim(p, "d1", "permit-1", NOW, lease=MINE)
        second, existing = await ledger.claim(p, "d1", "permit-2", NOW, lease=MINE)
        assert first and not second
        assert existing == entry
        assert entry.proposal == p
        assert entry.state == "CLAIMED" and entry.permit_id == "permit-1"
        assert entry.claimed_at == NOW and entry.result is None and not entry.outcome_audited
        assert await ledger.get(p.action_id) == entry
        assert await ledger.get("no-such-action") is None

    async def test_concurrent_claims_have_one_winner(self, backend: Backend) -> None:
        make = ledgers(backend)
        p = proposal()
        results = await asyncio.gather(
            *(make().claim(p, "d1", f"permit-{n}", NOW, lease=MINE) for n in range(8))
        )
        winners = [entry for won, entry in results if won]
        assert len(winners) == 1
        assert all(entry == winners[0] for _, entry in results)

    async def test_tokens_differ_per_action(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        a = (await ledger.claim(proposal("a"), "d", "p", NOW, lease=MINE))[1]
        b = (await ledger.claim(proposal("b"), "d", "p", NOW, lease=MINE))[1]
        assert a.token != b.token

    async def test_transition_records_and_keeps_the_result(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
        unknown = await ledger.transition(
            entry.action_id, expected="CLAIMED", new="UNKNOWN", token=entry.token, now=LATER,
            result=OK,
        )  # fmt: skip
        assert unknown.state == "UNKNOWN" and unknown.result == OK and unknown.updated_at == LATER
        settled = await ledger.transition(
            entry.action_id, expected="UNKNOWN", new="SUCCEEDED", token=entry.token, now=LATER
        )
        assert settled.result == OK  # no new result: the recorded one stays
        assert await ledger.get(entry.action_id) == settled

    async def test_transition_conflicts(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
        with pytest.raises(LedgerConflict):
            await ledger.transition(
                entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token + 99,
                now=LATER,
            )  # fmt: skip
        await ledger.transition(
            entry.action_id, expected="CLAIMED", new="FAILED", token=entry.token, now=LATER
        )
        with pytest.raises(LedgerConflict):
            await ledger.transition(
                entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token, now=LATER
            )
        with pytest.raises(LedgerConflict):
            await ledger.transition("missing", expected="CLAIMED", new="FAILED", token=1, now=NOW)

    async def test_disallowed_transition_is_refused(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
        with pytest.raises(ValueError, match="not allowed"):
            await ledger.transition(
                entry.action_id, expected="CLAIMED", new="COMPENSATED", token=entry.token, now=NOW
            )

    async def test_take_over_fences_out_the_old_holder(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
        taken = await ledger.take_over(entry.action_id, token=entry.token, now=LATER, lease=MINE)
        assert taken.token != entry.token and taken.state == "CLAIMED"
        with pytest.raises(LedgerConflict):  # the old holder wakes up late
            await ledger.transition(
                entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token, now=LATER
            )
        with pytest.raises(LedgerConflict):
            await ledger.take_over(entry.action_id, token=entry.token, now=LATER, lease=MINE)
        done = await ledger.transition(
            entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=taken.token, now=LATER,
            result=OK,
        )  # fmt: skip
        with pytest.raises(LedgerConflict):  # a settled action cannot be taken over
            await ledger.take_over(entry.action_id, token=done.token, now=LATER, lease=MINE)

    async def test_concurrent_take_overs_have_one_winner(self, backend: Backend) -> None:
        make = ledgers(backend)
        _, entry = await make().claim(proposal(), "d1", "p", NOW, lease=MINE)
        results = await asyncio.gather(
            *(
                make().take_over(entry.action_id, token=entry.token, now=LATER, lease=MINE)
                for _ in range(6)
            ),
            return_exceptions=True,
        )
        assert sum(not isinstance(r, BaseException) for r in results) == 1
        assert all(isinstance(r, LedgerConflict) for r in results if isinstance(r, BaseException))

    async def test_claims_are_held_under_a_lease(self, backend: Backend) -> None:
        """GO condition 4: only the holder, or anyone once the lease expires, can take over."""
        ledger = ledgers(backend)()
        mine = Lease(holder="worker-a", until=LATER)
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=mine)
        assert (entry.claimed_by, entry.lease_expires_at) == ("worker-a", LATER)
        assert entry.held_by_other("worker-b", NOW) and not entry.held_by_other("worker-a", NOW)

        theirs = Lease(holder="worker-b", until=LATER + timedelta(minutes=5))
        with pytest.raises(LedgerConflict, match="held by worker-a"):  # a live lease
            await ledger.take_over(entry.action_id, token=entry.token, now=NOW, lease=theirs)
        assert await ledger.get(entry.action_id) == entry  # untouched

        again = await ledger.take_over(  # the holder itself, restarted
            entry.action_id, token=entry.token, now=NOW, lease=mine
        )
        assert again.token != entry.token and again.claimed_by == "worker-a"

        taken = await ledger.take_over(  # the lease has expired
            entry.action_id, token=again.token, now=LATER, lease=theirs
        )
        assert (taken.claimed_by, taken.lease_expires_at) == ("worker-b", theirs.until)
        with pytest.raises(LedgerConflict):  # now worker-a is the one locked out
            await ledger.take_over(entry.action_id, token=taken.token, now=LATER, lease=mine)

    async def test_workers_racing_on_an_expired_claim_have_one_winner(
        self, backend: Backend
    ) -> None:
        make = ledgers(backend)
        _, entry = await make().claim(proposal(), "d1", "p", NOW, lease=MINE)
        results = await asyncio.gather(
            *(
                make().take_over(
                    entry.action_id,
                    token=entry.token,
                    now=LATER,
                    lease=Lease(holder=f"worker-{n}", until=LATER + timedelta(minutes=5)),
                )
                for n in range(6)
            ),
            return_exceptions=True,
        )
        winners = [r for r in results if isinstance(r, LedgerEntry)]
        assert len(winners) == 1
        assert all(isinstance(r, LedgerConflict) for r in results if r not in winners)
        assert await make().get(entry.action_id) == winners[0]

    async def test_mark_audited_needs_the_current_token(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
        await ledger.mark_audited(entry.action_id, token=entry.token + 99)
        assert not (await ledger.get(entry.action_id)).outcome_audited  # type: ignore[union-attr]
        await ledger.mark_audited(entry.action_id, token=entry.token)
        assert (await ledger.get(entry.action_id)).outcome_audited  # type: ignore[union-attr]
        moved = await ledger.transition(
            entry.action_id, expected="CLAIMED", new="UNKNOWN", token=entry.token, now=LATER
        )
        assert not moved.outcome_audited  # a new outcome needs its own audit entry

    async def test_in_state(self, backend: Backend) -> None:
        ledger = ledgers(backend)()
        await ledger.claim(proposal("a"), "d", "p", NOW, lease=MINE)
        _, b = await ledger.claim(proposal("b"), "d", "p", NOW, lease=MINE)
        await ledger.transition("b", expected="CLAIMED", new="UNKNOWN", token=b.token, now=LATER)
        assert [e.action_id for e in await ledger.in_state("CLAIMED")] == ["a"]
        assert [e.action_id for e in await ledger.in_state("UNKNOWN")] == ["b"]
        assert await ledger.in_state("SUCCEEDED") == []


# --- Authorisation store ----------------------------------------------------------------------


def permit(permit_id: str = "permit_1", action_id: str = "run-1:c1", **overrides: Any) -> Permit:
    fields: dict[str, Any] = {
        "permit_id": permit_id,
        "action_id": action_id,
        "digest": "d1",
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "thread_id": "thread-1",
        "actor_id": "credit_control",
        "tool": "gmail.send_reminder",
        "risk": "external_message",
        "policy_version": "credit-v1",
        "issued_at": NOW,
        "expires_at": LATER,
    }
    return Permit(**(fields | overrides))


def approval(approval_id: str = "appr-1", **overrides: Any) -> ApprovalRecord:
    fields: dict[str, Any] = {
        "approval_id": approval_id,
        "action_id": "run-1:c1",
        "digest": "d1",
        "reviewer": "owner@client.ie",
        "decided_at": NOW,
        "expires_at": LATER,
    }
    return ApprovalRecord(**(fields | overrides))


class TestAuthorisation:
    async def test_permit_round_trips_and_is_spent_once(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_permit(permit())
        assert await store.get_permit("permit_1") == permit()
        assert await store.get_permit("permit_none") is None
        assert await store.consume_permit("permit_1")
        assert not await store.consume_permit("permit_1")
        assert not await store.consume_permit("permit_none")
        assert await store.get_permit("permit_1") == replace(permit(), consumed=True)

    async def test_concurrent_permit_spends_have_one_winner(self, backend: Backend) -> None:
        make = auth_stores(backend)
        await make().save_permit(permit())
        spent = await asyncio.gather(*(make().consume_permit("permit_1") for _ in range(8)))
        assert sorted(spent) == [False] * 7 + [True]

    async def test_count_permits(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_permit(permit("p1", "a1"))
        await store.save_permit(permit("p2", "a1"))  # the same action again: counted once
        await store.save_permit(permit("p3", "a2", tool="gmail.reply"))
        await store.save_permit(permit("p4", "a3", tool="xero.find_invoice", risk="read"))
        await store.save_permit(permit("p5", "a4", thread_id="thread-2"))
        assert await store.count_permits("thread-1", risks=["external_message"]) == 2
        assert await store.count_permits("thread-1", tools=["gmail.send_reminder"]) == 1
        assert await store.count_permits("thread-1", tools=["gmail.reply"], risks=["read"]) == 2
        assert (
            await store.count_permits(
                "thread-1", risks=["external_message"], exclude_action_id="a1"
            )
            == 1
        )
        assert await store.count_permits("thread-1") == 0
        assert await store.count_permits("thread-9", risks=["external_message"]) == 0

    async def test_pending_proposals(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        pending = PendingProposal(proposal(), "d1", "first contact", ("r1", "r2"), NOW)
        await store.save_pending(pending)
        assert await store.get_pending("run-1:c1") == pending
        asked_again = replace(pending, digest="d2", rule_ids=("r3",), created_at=LATER)
        await store.save_pending(asked_again)
        assert await store.get_pending("run-1:c1") == asked_again
        await store.clear_pending("run-1:c1")
        await store.clear_pending("run-1:c1")  # clearing twice is harmless
        assert await store.get_pending("run-1:c1") is None

    async def test_approval_matches_action_digest_and_expiry(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_approval(approval())
        assert await store.consume_approval("run-1:c1", "other-digest", NOW) is None
        assert await store.consume_approval("other-action", "d1", NOW) is None
        assert await store.consume_approval("run-1:c1", "d1", LATER) is None  # expired
        used = await store.consume_approval("run-1:c1", "d1", NOW)
        assert used == replace(approval(), consumed=True)
        assert await store.consume_approval("run-1:c1", "d1", NOW) is None  # single use

    async def test_oldest_approval_first_and_release(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_approval(approval("appr-b"))
        await store.save_approval(approval("appr-a"))
        first = await store.consume_approval("run-1:c1", "d1", NOW)
        assert first is not None and first.approval_id == "appr-b"
        await store.release_approval("appr-b")
        again = await store.consume_approval("run-1:c1", "d1", NOW)
        assert again is not None and again.approval_id == "appr-b"

    async def test_concurrent_approval_spends_have_one_winner(self, backend: Backend) -> None:
        make = auth_stores(backend)
        await make().save_approval(approval())
        used = await asyncio.gather(
            *(make().consume_approval("run-1:c1", "d1", NOW) for _ in range(8))
        )
        assert sum(u is not None for u in used) == 1

    async def test_grant_links_the_approval_to_its_permit(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        assert await store.find_grant("run-1:c1", "d1") is None
        await store.save_approval(approval())
        used = await store.consume_approval("run-1:c1", "d1", NOW, permit_id="permit_1")
        assert used == replace(approval(), consumed=True, permit_id="permit_1")

        grant = await store.find_grant("run-1:c1", "d1")  # spent, permit not yet saved
        assert grant is not None and grant.approval == used and grant.permit is None
        await store.save_permit(permit())
        grant = await store.find_grant("run-1:c1", "d1")
        assert grant is not None and grant.permit == permit()
        assert await store.find_grant("run-1:c1", "other-digest") is None
        assert await store.find_grant("other-action", "d1") is None

        await store.release_approval("appr-1")
        assert await store.find_grant("run-1:c1", "d1") is None

    async def test_latest_grant_wins(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_approval(approval("appr-a"))
        await store.save_approval(approval("appr-b"))
        await store.consume_approval("run-1:c1", "d1", NOW, permit_id="permit_a")
        await store.consume_approval("run-1:c1", "d1", NOW, permit_id="permit_b")
        grant = await store.find_grant("run-1:c1", "d1")
        assert grant is not None and grant.approval.approval_id == "appr-b"

    async def test_saving_a_permit_again_keeps_the_first(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        await store.save_permit(permit())
        await store.save_permit(permit(expires_at=LATER + timedelta(hours=1)))
        assert await store.get_permit("permit_1") == permit()

    async def test_turn_slot_goes_to_the_first_claimant(self, backend: Backend) -> None:
        store = auth_stores(backend)()
        assert await store.claim_turn_slot("run-1", 0, "a1") == "a1"
        assert await store.claim_turn_slot("run-1", 0, "a2") == "a1"
        assert await store.claim_turn_slot("run-1", 1, "a2") == "a2"
        assert await store.claim_turn_slot("run-2", 0, "a3") == "a3"

    async def test_concurrent_turn_slot_claims_agree(self, backend: Backend) -> None:
        make = auth_stores(backend)
        holders = await asyncio.gather(
            *(make().claim_turn_slot("run-1", 0, f"a{n}") for n in range(8))
        )
        assert len(set(holders)) == 1


# --- Checkpoints ------------------------------------------------------------------------------

MESSAGES = '[{"kind":"request","parts":[{"content":"Chase INV-2041 for the café: €1,840"}]}]'


def thread_checkpoint(**overrides: Any) -> ThreadCheckpoint:
    fields: dict[str, Any] = {
        "thread_id": "thread-1",
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "actor_id": "credit_control",
        "status": "awaiting_approval",
        "segments": 1,
        "run_id": "run-1",
        "policy_version": "credit-v1",
        "messages_json": MESSAGES.encode(),
        "pending": (
            PendingCall(
                call_id="call-1",
                action_id="run-1:call-1",
                tool="gmail.send_reminder",
                args=dict(proposal().args),
                digest="d1",
                reason="first contact",
                rule_ids=("policy:credit-v1:0:external_message",),
            ),
        ),
        "usage_json": b'{"requests": 2, "input_tokens": 410}',
        "spend_eur": Decimal("0.004215"),
        "updated_at": NOW,
        "history": ("run-0",),
    }
    return ThreadCheckpoint(**(fields | overrides))


def workflow_checkpoint(**overrides: Any) -> WorkflowCheckpoint:
    fields: dict[str, Any] = {
        "thread_id": "thread-1",
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "actor_id": "credit_control",
        "workflow": "credit_control",
        "status": "awaiting_approval",
        "segments": 1,
        "run_id": "run-1",
        "policy_version": "credit-v1",
        "turn": 2,
        "trigger": {"message_id": "m-1", "sender": "accounts@buyer.ie", "body": "Hi €"},
        "judgement": {"intent": "chase", "invoice_id": "INV-2041"},
        "steps": (
            StepRecord(
                step="lookup",
                action_id="run-1:lookup",
                tool="xero.find_invoice",
                args={"invoice_id": "INV-2041"},
                verdict="allow",
                result=OK.model_dump(mode="json"),
            ),
        ),
        "pending": PendingStep(
            step="remind",
            action_id="run-1:remind",
            tool="gmail.send_reminder",
            args=dict(proposal().args),
            digest="d1",
            reason="first contact",
            rule_ids=("r1",),
        ),
        "llm_calls": 1,
        "input_tokens": 300,
        "output_tokens": 40,
        "spend_eur": Decimal("0.0012"),
        "updated_at": NOW,
    }
    return WorkflowCheckpoint(**(fields | overrides))


class TestCheckpoints:
    async def test_thread_checkpoint_round_trips(self, backend: Backend) -> None:
        store = thread_stores(backend)()
        assert await store.get("thread-1") is None
        saved = await store.save(thread_checkpoint(), expected_revision=0)
        assert saved.revision == 1
        assert await store.get("thread-1") == saved

    async def test_workflow_checkpoint_round_trips(self, backend: Backend) -> None:
        store = workflow_stores(backend)()
        saved = await store.save(workflow_checkpoint(), expected_revision=0)
        assert await store.get("thread-1") == saved
        cleared = await store.save(
            replace(saved, pending=None, judgement=None), expected_revision=1
        )
        assert await store.get("thread-1") == cleared

    async def test_saves_are_compare_and_swap(self, backend: Backend) -> None:
        store = thread_stores(backend)()
        first = await store.save(thread_checkpoint(), expected_revision=0)
        with pytest.raises(RevisionConflict):  # not new any more
            await store.save(thread_checkpoint(), expected_revision=0)
        second = await store.save(replace(first, status="completed"), expected_revision=1)
        assert second.revision == 2
        with pytest.raises(RevisionConflict):  # a stale writer
            await store.save(replace(first, status="failed"), expected_revision=1)
        with pytest.raises(RevisionConflict):  # an update to a thread that does not exist
            await store.save(thread_checkpoint(thread_id="thread-9"), expected_revision=1)
        assert await store.get("thread-1") == second

    async def test_concurrent_saves_have_one_winner(self, backend: Backend) -> None:
        make = thread_stores(backend)
        await make().save(thread_checkpoint(), expected_revision=0)
        results = await asyncio.gather(
            *(make().save(thread_checkpoint(segments=n), expected_revision=1) for n in range(2, 8)),
            return_exceptions=True,
        )
        winners = [r for r in results if isinstance(r, ThreadCheckpoint)]
        assert len(winners) == 1
        assert all(isinstance(r, RevisionConflict) for r in results if r not in winners)
        assert await make().get("thread-1") == winners[0]

    async def test_the_same_run_saving_again_gets_its_save_back(self, backend: Backend) -> None:
        """GO condition 3: a run recovered after saving, before DBOS recorded the save."""
        store = thread_stores(backend)()
        first = await store.save(thread_checkpoint(), expected_revision=0, run_id="run-1")
        again = await store.save(thread_checkpoint(), expected_revision=0, run_id="run-1")
        assert again == first and await store.get("thread-1") == first

        second = await store.save(
            replace(first, status="completed"), expected_revision=1, run_id="run-1"
        )
        assert second.revision == 2
        assert (
            await store.save(
                replace(first, status="completed"), expected_revision=1, run_id="run-1"
            )
            == second
        )

    async def test_only_the_same_run_and_the_next_revision_count(self, backend: Backend) -> None:
        store = workflow_stores(backend)()
        first = await store.save(workflow_checkpoint(), expected_revision=0, run_id="run-1")
        with pytest.raises(RevisionConflict):  # not a durable run: never re-done
            await store.save(workflow_checkpoint(), expected_revision=0)
        with pytest.raises(RevisionConflict):  # another run
            await store.save(workflow_checkpoint(), expected_revision=0, run_id="run-2")
        await store.save(
            replace(first, run_id="run-2", status="completed"), expected_revision=1, run_id="run-2"
        )
        with pytest.raises(RevisionConflict):  # run-1's save was since built on by run-2
            await store.save(workflow_checkpoint(), expected_revision=0, run_id="run-1")
        assert (await store.get("thread-1")).run_id == "run-2"  # type: ignore[union-attr]

    async def test_the_two_kinds_are_separate(self, backend: Backend) -> None:
        await thread_stores(backend)().save(thread_checkpoint(), expected_revision=0)
        assert await workflow_stores(backend)().get("thread-1") is None


# --- Events -----------------------------------------------------------------------------------


def start_event(event_id: str = "evt-1") -> StartEvent:
    return StartEvent(
        event_id=event_id,
        thread_id="thread-1",
        client_id="demo-client",
        agent_id="credit_control",
        actor_id="credit_control",
        prompt="Chase INV-2041.",
        email=InboundEmail(
            message_id="m-1", sender="accounts@buyer.ie", subject="INV-2041", body="Paid? €"
        ),
    )


def approval_event(event_id: str = "evt-2") -> ApprovalEvent:
    return ApprovalEvent(
        event_id=event_id,
        thread_id="thread-1",
        action_id="run-1:c1",
        reviewer="owner@client.ie",
        decision=Edit(args={"invoice_id": "INV-2041", "message": "Kind reminder."}),
    )


class TestEvents:
    async def test_events_round_trip_and_are_taken_once(self, backend: Backend) -> None:
        events = event_stores(backend)()
        assert await events.put(start_event()) == "evt-1"
        await events.put(approval_event())
        assert await events.take_start("evt-1") == start_event()
        assert await events.take_approval("evt-2") == approval_event()
        with pytest.raises(EventAlreadyProcessed):
            await events.take_start("evt-1")
        with pytest.raises(EventAlreadyProcessed):
            await events.take_approval("evt-2")

    async def test_the_run_that_took_an_event_gets_it_back(self, backend: Backend) -> None:
        """GO condition 3: a run recovered after taking its event, before DBOS recorded it."""
        events = event_stores(backend)()
        await events.put(start_event())
        await events.put(approval_event())
        assert await events.take_start("evt-1", run_id="evt-1") == start_event()
        assert await events.take_start("evt-1", run_id="evt-1") == start_event()
        assert await event_stores(backend)().take_start("evt-1", run_id="evt-1") == start_event()
        with pytest.raises(EventAlreadyProcessed):  # another run
            await events.take_start("evt-1", run_id="evt-9")
        with pytest.raises(EventAlreadyProcessed):  # not a durable run (E6)
            await events.take_start("evt-1")
        with pytest.raises(UnknownEvent):  # still checked for its kind
            await events.take_approval("evt-1", run_id="evt-1")

        await events.take_approval("evt-2")  # taken outside a durable run
        with pytest.raises(EventAlreadyProcessed):  # so no run can claim it took it
            await events.take_approval("evt-2", run_id="evt-2")

    async def test_unknown_duplicate_and_wrong_kind(self, backend: Backend) -> None:
        events = event_stores(backend)()
        with pytest.raises(UnknownEvent):
            await events.take_start("missing")
        await events.put(start_event())
        with pytest.raises(ValueError, match="already exists"):
            await events.put(start_event())
        with pytest.raises(UnknownEvent):
            await events.take_approval("evt-1")

    async def test_concurrent_takes_have_one_winner(self, backend: Backend) -> None:
        make = event_stores(backend)
        await make().put(start_event())
        results = await asyncio.gather(
            *(make().take_start("evt-1") for _ in range(8)), return_exceptions=True
        )
        assert sum(isinstance(r, StartEvent) for r in results) == 1
        assert all(
            isinstance(r, EventAlreadyProcessed) for r in results if isinstance(r, Exception)
        )


# --- Postgres only: roles, failures, migrations -----------------------------------------------


@pytest.mark.integration
class TestPostgresRoles:
    """Each component's role can do its own job and nothing else (migration 0002)."""

    async def test_each_component_does_its_job_under_its_role(self, dsn: str, schema: str) -> None:
        kw: dict[str, Any] = {"schema": schema}
        async with (
            PostgresAuthorisationStore(dsn, role=GATE_ROLE, **kw) as gate,
            PostgresAuthorisationStore(dsn, role=EXECUTOR_ROLE, **kw) as executor_store,
            PostgresActionLedger(dsn, role=EXECUTOR_ROLE, **kw) as ledger,
            PostgresAuthorisationStore(dsn, role=APPROVALS_ROLE, **kw) as approvals,
            PostgresEventStore(dsn, role=APPROVALS_ROLE, **kw) as approval_events,
            PostgresEventStore(dsn, role=RUNNER_ROLE, **kw) as runner_events,
            PostgresThreadStateStore(dsn, role=RUNNER_ROLE, **kw) as state,
        ):
            # The gate asks; the approval service records the owner's decision and an event.
            await gate.claim_turn_slot("run-1", 2, "run-1:c1")
            await gate.save_pending(PendingProposal(proposal(), "d1", "first contact", (), NOW))
            assert await approvals.get_pending("run-1:c1") is not None
            await approvals.save_approval(approval())
            await approvals.clear_pending("run-1:c1")  # the decision closes the request
            await gate.save_pending(PendingProposal(proposal(), "d1", "asked again", (), NOW))
            await approval_events.put(approval_event())
            # The runner takes the event and checkpoints.
            await runner_events.take_approval("evt-2", run_id="evt-2")
            await runner_events.take_approval("evt-2", run_id="evt-2")  # recovered (taken_by)
            saved = await state.save(thread_checkpoint(), expected_revision=0)
            assert (
                await state.save(thread_checkpoint(), expected_revision=0, run_id="run-1") == saved
            )
            # The gate spends the approval and issues a permit; the executor spends it.
            spent = await gate.consume_approval("run-1:c1", "d1", NOW, permit_id="permit_1")
            assert spent is not None
            assert await gate.find_grant("run-1:c1", "d1") is not None
            await gate.clear_pending("run-1:c1")
            await gate.save_permit(permit())
            assert await gate.count_permits("thread-1", risks=["external_message"]) == 1
            assert await executor_store.get_permit("permit_1") is not None
            assert await executor_store.consume_permit("permit_1")
            _, entry = await ledger.claim(proposal(), "d1", "permit_1", NOW, lease=MINE)
            taken = await ledger.take_over(entry.action_id, token=entry.token, now=NOW, lease=MINE)
            await ledger.transition(
                entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=taken.token, now=NOW,
                result=OK,
            )  # fmt: skip
            await ledger.mark_audited(entry.action_id, token=taken.token)

    @pytest.mark.parametrize(
        ("role", "attempt"),
        [
            (RUNNER_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).get_permit("x")),
            (RUNNER_ROLE, lambda d, s, r: PostgresActionLedger(d, schema=s, role=r).get("x")),
            (RUNNER_ROLE, lambda d, s, r: PostgresEventStore(d, schema=s, role=r).put(start_event())),
            (GATE_ROLE, lambda d, s, r: PostgresActionLedger(d, schema=s, role=r).get("x")),
            (GATE_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).consume_permit("x")),
            (GATE_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).save_approval(approval())),
            (GATE_ROLE, lambda d, s, r: PostgresThreadStateStore(d, schema=s, role=r).get("t")),
            (EXECUTOR_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).save_permit(permit())),
            (EXECUTOR_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).consume_approval("a", "d", NOW)),
            (EXECUTOR_ROLE, lambda d, s, r: PostgresEventStore(d, schema=s, role=r).take_start("x")),
            (APPROVALS_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).consume_approval("a", "d", NOW)),
            (APPROVALS_ROLE, lambda d, s, r: PostgresAuthorisationStore(d, schema=s, role=r).save_permit(permit())),
            (APPROVALS_ROLE, lambda d, s, r: PostgresEventStore(d, schema=s, role=r).take_start("x")),
            (APPROVALS_ROLE, lambda d, s, r: PostgresThreadStateStore(d, schema=s, role=r).get("t")),
        ],
    )  # fmt: skip
    async def test_a_role_cannot_do_another_components_job(
        self, dsn: str, schema: str, role: str, attempt: Callable[..., Any]
    ) -> None:
        with pytest.raises(StoreUnavailable, match="permission denied"):
            await attempt(dsn, schema, role)

    async def test_public_has_no_access(self, schema: str, admin: AsyncConn) -> None:
        cur = await admin.execute(
            "SELECT table_name, privilege_type FROM information_schema.role_table_grants"
            " WHERE table_schema = %s AND grantee = 'PUBLIC'",
            (schema,),
        )
        assert await cur.fetchall() == []


@pytest.mark.integration
class TestPostgresFailures:
    async def test_unreachable_database_raises_store_unavailable(
        self, dsn: str, schema: str
    ) -> None:
        bad = make_conninfo(dsn, password="definitely-not-the-password")
        async with PostgresActionLedger(bad, schema=schema) as ledger:
            with pytest.raises(StoreUnavailable):
                await ledger.get("x")

    async def test_store_unavailable_pickles(self, dsn: str) -> None:
        # DBOS records a step's exception with pickle (T10 Section 4.2).
        async with PostgresEventStore(dsn, schema="sme_no_such_schema") as events:
            with pytest.raises(StoreUnavailable) as caught:
                await events.take_start("x")
        restored = pickle.loads(pickle.dumps(caught.value))
        assert isinstance(restored, StoreUnavailable) and str(restored) == str(caught.value)

    async def test_reconnects_after_the_connection_is_killed(
        self, dsn: str, schema: str, admin: AsyncConn
    ) -> None:
        name = f"sme-test-{schema}"
        async with PostgresEventStore(dsn, schema=schema, application_name=name) as events:
            await events.put(start_event("evt-1"))
            await admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE application_name = %s",
                (name,),
            )
            # The first call on the dead connection fails closed; the next one reconnects.
            try:
                await events.put(start_event("evt-2"))
            except StoreUnavailable:
                await events.put(start_event("evt-2"))
            assert await events.take_start("evt-2") == start_event("evt-2")

    async def test_migrations_are_idempotent(self, schema: str, admin: AsyncConn) -> None:
        assert await apply_migrations(admin, schema=schema) == []
