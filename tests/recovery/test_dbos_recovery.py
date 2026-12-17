"""T9: both styles as DBOS workflows on Postgres, with crash recovery (E13).

The matter in every test is E4: a first-contact reminder for unpaid INV-2041. The first segment
ends on ask; the owner approves; the approval event starts a second segment, which sends.

Crashes are injected at the four points the note names. After each, a new process boots, DBOS
recovers the segment, and the matter must complete with one confirmed send, or an UNKNOWN outcome
awaiting reconciliation, and never two sends. "Never two sends" is checked at the vendor: the
fake Gmail is called once for the reminder, whatever happened.

Every test runs twice (``stores``): on the Phase 1 in-memory stores, and on the Phase 2 Postgres
stores (P2-1), each component under its own database role. The crash is still simulated in one
process here; the real process kill comes next (DBOS GO condition 1).

Needs ``SME_DATABASE_URL``. Each test uses its own schemas for the audit log, stores and DBOS.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from typing import Any, Literal

import psycopg
import pytest
from dbos import DBOS
from psycopg import sql
from support.durable import (
    AUDIT_WRITER,
    SENDS,
    CrashPlan,
    CrashPoint,
    DurableStack,
    Process,
    Stores,
    Style,
    first_contact_world,
    model,
)

from sme_agent_framework.audit.postgres import PostgresAuditSink, read_entries, verify_chain
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.execution.idempotency import LedgerEntry
from sme_agent_framework.persistence.dbos_adapter import recorded_steps, segment_result
from sme_agent_framework.runner.durable import STEP_EXECUTE, STEP_GATE
from sme_agent_framework.runner.events import Approve

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]
Segment = Literal["start", "resume"]
MakeStack = Callable[..., DurableStack]

pytestmark = [pytest.mark.recovery, pytest.mark.anyio]

STYLES: tuple[Style, ...] = ("agent_loop", "fixed_workflow")


# --- Fixtures ---------------------------------------------------------------------------------


@pytest.fixture
async def audit(dsn: str, schema: str) -> AsyncIterator[PostgresAuditSink]:
    async with PostgresAuditSink(dsn, schema=schema, role=AUDIT_WRITER) as sink:
        yield sink


@pytest.fixture
async def dbos_schema(admin: AsyncConn, schema: str) -> AsyncIterator[str]:
    name = f"{schema}_dbos"
    try:
        yield name
    finally:
        DBOS.destroy(destroy_registry=True)  # if a test left DBOS running
        await admin.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name))
        )


@pytest.fixture(params=["memory", "postgres"])
def stores(request: pytest.FixtureRequest) -> Stores:
    return request.param  # type: ignore[no-any-return]


@pytest.fixture
async def make(
    registry: ToolRegistry,
    dsn: str,
    schema: str,
    dbos_schema: str,
    audit: PostgresAuditSink,
    stores: Stores,
) -> AsyncIterator[MakeStack]:
    built: list[DurableStack] = []

    def build(style: Style, **kw: Any) -> DurableStack:
        stack = DurableStack(
            registry=registry,
            style=style,
            database_url=dsn,
            audit_schema=schema,
            dbos_schema=dbos_schema,
            audit=audit,
            world_data=first_contact_world(),
            stores=stores,
            **kw,
        )
        built.append(stack)
        return stack

    try:
        yield build
    finally:
        for stack in built:
            await stack.close()


# --- Driving a matter -------------------------------------------------------------------------


async def run_matter(
    s: DurableStack, plan: CrashPlan | None = None, crash_in: Segment = "resume"
) -> tuple[Process, str, str]:
    """Start, approve and resume the matter, crashing where ``plan`` says. After a crash a new
    process boots and DBOS recovers the segment. Returns the last process and both event IDs."""
    process = s.boot(model(s.style), plan)

    start = await s.start_event()
    if plan is not None and crash_in == "start":
        plan.arm()
    if await s.run_until_crash(process, "start", start):
        process = s.boot(model(s.style))
        await segment_result(start)
    assert await s.status() == "awaiting_approval"
    assert s.world.gmail.sent == []

    approval = await s.decide(Approve())
    if plan is not None and crash_in == "resume":
        plan.arm()
    if await s.run_until_crash(process, "resume", approval):
        process = s.boot(model(s.style))
        await segment_result(approval)
    return process, start, approval


async def send_entry(s: DurableStack) -> LedgerEntry:
    entries = [
        e
        for state in ("SUCCEEDED", "FAILED", "UNKNOWN", "CLAIMED")
        for e in await s.ledger.in_state(state)
        if e.proposal.tool == SENDS
    ]
    assert len(entries) == 1, entries
    return entries[0]


def send_attempts(s: DurableStack) -> int:
    return sum(a.tool == SENDS for a in s.vendor["gmail"].attempts)


async def assert_segments_succeeded(*event_ids: str) -> None:
    for event_id in event_ids:
        status = await DBOS.get_workflow_status_async(event_id)
        assert status is not None and status.status == "SUCCESS", (event_id, status)


# --- Without a crash: T7 and T8 as DBOS workflows ---------------------------------------------


@pytest.mark.parametrize("style", STYLES)
async def test_matter_runs_as_dbos_workflows(
    make: MakeStack, admin: AsyncConn, style: Style
) -> None:
    s = make(style)
    _, start, approval = await run_matter(s)

    assert await s.status() == "completed"
    assert send_attempts(s) == 1 and len(s.world.gmail.sent) == 1
    assert (await send_entry(s)).state == "SUCCEEDED"
    await assert_segments_succeeded(start, approval)
    assert (await verify_chain(admin)).ok

    # Every gate decision and executor call was recorded as a DBOS step.
    first, second = await recorded_steps(start), await recorded_steps(approval)
    assert first.count(STEP_GATE) == 3 and first.count(STEP_EXECUTE) == 2  # 2 reads, ask on send
    assert second.count(STEP_GATE) == 1 and second.count(STEP_EXECUTE) == 1  # the approved send
    s.shutdown()


@pytest.mark.parametrize("style", STYLES)
async def test_same_event_never_runs_two_segments(make: MakeStack, style: Style) -> None:
    s = make(style)
    process, start, approval = await run_matter(s)
    # The workflow ID is the event ID: DBOS returns the finished segment; nothing runs again.
    assert await process.segments.start(start) == start
    assert await process.segments.resume(approval) == approval
    assert send_attempts(s) == 1
    assert await s.status() == "completed"
    s.shutdown()


# --- E13: crash recovery ----------------------------------------------------------------------

CASES: list[tuple[Style, CrashPoint, Segment]] = [
    ("agent_loop", "before_model_call", "start"),
    ("agent_loop", "before_model_call", "resume"),  # the model call after the send
    ("agent_loop", "after_gate_decision", "start"),  # the first read's allow
    ("agent_loop", "after_gate_decision", "resume"),  # the approved send's allow
    ("agent_loop", "after_send", "resume"),
    ("agent_loop", "before_ledger_commit", "resume"),
    ("fixed_workflow", "before_model_call", "start"),  # the judgement
    ("fixed_workflow", "after_gate_decision", "start"),
    ("fixed_workflow", "after_gate_decision", "resume"),
    ("fixed_workflow", "after_send", "resume"),
    ("fixed_workflow", "before_ledger_commit", "resume"),
    # GO condition 3: the event taken, or the checkpoint saved, before DBOS recorded the step.
    *(
        (style, point, segment)
        for style in STYLES
        for point in ("inside_event_step", "inside_save_step")
        for segment in ("start", "resume")
    ),
]


@pytest.mark.parametrize(
    ("style", "point", "segment"), CASES, ids=[f"{s}-{p}-{g}" for s, p, g in CASES]
)
async def test_e13_crash_recovery(
    make: MakeStack, admin: AsyncConn, style: Style, point: CrashPoint, segment: Segment
) -> None:
    s = make(style)
    plan = CrashPlan(point)
    _, start, approval = await run_matter(s, plan, crash_in=segment)

    assert plan.fired, "the crash was never reached"
    assert s.boots == 2  # the original process and one restart
    assert await s.status() == "completed"
    await assert_segments_succeeded(start, approval)

    # One confirmed send, and the vendor was asked to send exactly once.
    assert send_attempts(s) == 1 and len(s.world.gmail.sent) == 1
    entry = await send_entry(s)
    assert entry.state == "SUCCEEDED"

    # The audit trail is intact and says what happened to the send.
    assert (await verify_chain(admin)).ok
    trail = await read_entries(admin, action_id=entry.action_id)
    # Exactly the no-crash trail: the recorded allow was re-used, not judged again, and there
    # was one dispatch.
    assert [e.entry.kind for e in trail] == [
        "decision",
        "approval",
        "decision",
        "dispatch",
        "outcome",
    ]
    outcomes = [e.entry.payload for e in trail if e.entry.kind == "outcome"]
    assert [o["state"] for o in outcomes] == ["SUCCEEDED"]
    # A crash between the send and the ledger commit is settled by asking the vendor.
    assert outcomes[0]["reconciled"] is (point in {"after_send", "before_ledger_commit"})
    s.shutdown()


# Crashes inside the gate, around the owner's approval (DBOS GO condition 2). For each: the
# decisions recorded for the send, and which of the allows was a recovered re-issue.
GATE_CASES: dict[CrashPoint, tuple[list[str], list[bool]]] = {
    # Permit saved, then died before DBOS recorded the decision: the same permit is returned and
    # nothing new is recorded.
    "inside_gate_step": (["ask", "allow"], [False]),
    # Approval spent, then died before the decision was audited: issued again, recorded once.
    "after_approval_spent": (["ask", "allow"], [True]),
    # Decision audited, then died before the permit was saved: issued again under the same ID.
    "before_permit_saved": (["ask", "allow", "allow"], [False, True]),
}
GATE_IDS = [(style, point) for style in STYLES for point in GATE_CASES]


@pytest.mark.parametrize(("style", "point"), GATE_IDS, ids=[f"{s}-{p}" for s, p in GATE_IDS])
async def test_crash_inside_the_gate_does_not_ask_the_owner_again(
    make: MakeStack, admin: AsyncConn, style: Style, point: CrashPoint
) -> None:
    s = make(style)
    plan = CrashPlan(point)
    _, start, approval = await run_matter(s, plan)

    assert plan.fired and s.boots == 2
    assert await s.status() == "completed"  # one approval was enough
    await assert_segments_succeeded(start, approval)
    assert send_attempts(s) == 1 and len(s.world.gmail.sent) == 1
    entry = await send_entry(s)
    assert entry.state == "SUCCEEDED"

    assert (await verify_chain(admin)).ok
    decisions, recovered = GATE_CASES[point]
    trail = await read_entries(admin, action_id=entry.action_id)
    sent = [e.entry.payload for e in trail if e.entry.kind == "decision"]
    assert [d["verdict"] for d in sent] == decisions
    allows = [d for d in sent if d["verdict"] == "allow"]
    assert [d.get("recovered", False) for d in allows] == recovered
    assert len({d["permit_id"] for d in allows}) == 1  # one permit, however often it was issued
    assert [e.entry.kind for e in trail].count("approval") == 1  # the owner was asked once
    s.shutdown()


@pytest.mark.parametrize("style", STYLES)
async def test_e13_unknown_when_vendor_cannot_confirm(
    make: MakeStack, admin: AsyncConn, style: Style
) -> None:
    """The send happened, the process died before recording it, and the vendor's search is
    down: the matter completes with the send UNKNOWN, awaiting reconciliation; nothing resent."""
    s = make(style, can_look=False)
    plan = CrashPlan("after_send")
    await run_matter(s, plan)

    assert plan.fired
    assert await s.status() == "completed"
    assert send_attempts(s) == 1 and len(s.world.gmail.sent) == 1
    entry = await send_entry(s)
    assert entry.state == "UNKNOWN"
    assert entry.result is not None and entry.result.data["code"] == "awaiting_reconciliation"
    s.shutdown()

    # Later, with the vendor's search back, reconciliation confirms the one send.
    s.can_look = True
    process = s.boot(model(style))
    settled = await process.executor.reconcile(entry.action_id)
    assert settled.state == "SUCCEEDED"
    assert send_attempts(s) == 1
    assert (await verify_chain(admin)).ok
    s.shutdown()
