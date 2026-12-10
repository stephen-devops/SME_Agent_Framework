"""T9: both styles as DBOS workflows on Postgres, with crash recovery (E13).

The matter in every test is E4: a first-contact reminder for unpaid INV-2041. The first segment
ends on ask; the owner approves; the approval event starts a second segment, which sends.

Crashes are injected at the four points the note names. After each, a new process boots, DBOS
recovers the segment, and the matter must complete with one confirmed send, or an UNKNOWN outcome
awaiting reconciliation, and never two sends. "Never two sends" is checked at the vendor: the
fake Gmail is called once for the reminder, whatever happened.

Needs ``SME_DATABASE_URL``. Each test uses its own schemas for the audit log and DBOS.
"""

from __future__ import annotations

import copy
from collections.abc import AsyncIterator, Callable
from typing import Any, Literal

import psycopg
import pytest
from dbos import DBOS
from psycopg import sql
from support.durable import AUDIT_WRITER, CrashPlan, CrashPoint, DurableStack, Process, Style
from support.harness import WORLD, Judge, Script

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
QUERY = {"intent": "invoice_query", "invoice_id": "INV-2041"}
FIND = {"invoice_id": "INV-2041"}
SEND = {
    "invoice_id": "INV-2041",
    "to": "accounts@buyer.ie",
    "subject": "Reminder",
    "body": "Reminder.",
}
SENDS = "gmail.send_reminder"


def model(style: Style) -> Script | Judge:
    """A fresh model client, as a new process would have. Both styles take the same steps."""
    if style == "fixed_workflow":
        return Judge(QUERY)
    return Script(
        [
            [("xero.find_invoice", FIND, "find_invoice")],
            [("xero.list_payments", FIND, "list_payments")],
            [("gmail.send_reminder", SEND, "send_reminder")],
            "Reminder sent.",
        ]
    )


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


@pytest.fixture
def make(
    registry: ToolRegistry, dsn: str, schema: str, dbos_schema: str, audit: PostgresAuditSink
) -> MakeStack:
    def build(style: Style, **kw: Any) -> DurableStack:
        world = copy.deepcopy(WORLD)
        world["gmail"]["known_contacts"] = []  # accounts@buyer.ie is a first contact: ask
        return DurableStack(
            registry=registry,
            style=style,
            database_url=dsn,
            audit_schema=schema,
            dbos_schema=dbos_schema,
            audit=audit,
            world_data=world,
            **kw,
        )

    return build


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


@pytest.mark.parametrize("style", STYLES)
async def test_crash_inside_gate_step_asks_the_owner_again(
    make: MakeStack, admin: AsyncConn, style: Style
) -> None:
    """Beyond the note's four points. The gate allowed the approved send, spending the approval,
    and the process died before DBOS recorded the decision. On recovery the gate judges the send
    again, finds no unused approval, and asks: safe (nothing sent), but the owner is asked twice.
    """
    s = make(style)
    plan = CrashPlan("inside_gate_step")
    process = s.boot(model(style), plan)
    start = await s.start_event()
    await s.run_until_crash(process, "start", start)
    approval = await s.decide(Approve())
    plan.arm()
    assert await s.run_until_crash(process, "resume", approval)

    s.boot(model(style))
    await segment_result(approval)
    assert await s.status() == "awaiting_approval"
    assert send_attempts(s) == 0 and s.world.gmail.sent == []
    assert (await verify_chain(admin)).ok
    decisions = [
        e.entry.payload["verdict"]
        for e in await read_entries(admin)
        if e.entry.kind == "decision" and e.entry.payload.get("tool") == SENDS
    ]
    assert decisions == ["ask", "allow", "ask"]  # the allow is recorded, then asked again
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
