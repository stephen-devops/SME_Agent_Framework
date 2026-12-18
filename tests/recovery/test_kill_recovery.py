"""E13 with a real process kill (DBOS GO condition 1; T10 Section 4.3).

Phase 1 simulated each crash by cancelling a task inside the test process, with the stores kept
in memory by the test. Here each segment runs in its own worker process (``support.kill_worker``)
on the Postgres stores, and the crash is a real one: the worker freezes at the crash point and the
test sends it SIGKILL (``kill -9``). Nothing in the dead process survives; what the next worker
finds is only what was committed to Postgres: the ledger, permits and approvals, events,
checkpoints, the audit log, DBOS's own tables and the vendor's sent mail.

After each kill the same command runs again in a fresh worker. ``DBOS.launch()`` recovers the
segment, and the matter must end with one confirmed send, or an UNKNOWN send awaiting
reconciliation, and never two. "Never two" is counted at the vendor: rows in its sent-mail table.

Needs ``SME_DATABASE_URL``. Slow (several worker processes per case), so marked ``kill``.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import psycopg
import pytest
from psycopg import sql
from support.durable import (
    AUDIT_WRITER,
    SENDS,
    CrashPoint,
    DurableStack,
    Style,
    first_contact_world,
)
from support.kill_worker import (
    CRASH,
    DONE,
    DRAINED,
    ELSEWHERE,
    ELSEWHERE_EXIT,
    RECONCILED,
    STRANDED,
    TAKE_OVER,
)
from support.vendor import create_sent_mail_table

from sme_agent_framework.audit.postgres import PostgresAuditSink, read_entries, verify_chain
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.execution.idempotency import LedgerEntry
from sme_agent_framework.runner.events import Approve

AsyncConn = psycopg.AsyncConnection[tuple[Any, ...]]
Segment = Literal["start", "resume"]

pytestmark = [pytest.mark.recovery, pytest.mark.kill, pytest.mark.anyio]

REPO = Path(__file__).resolve().parents[2]
WORKER_TIMEOUT = 120  # seconds, per worker process
STYLES: tuple[Style, ...] = ("agent_loop", "fixed_workflow")


# --- Worker processes -------------------------------------------------------------------------


@dataclass
class Worker:
    """Runs ``support.kill_worker`` processes against one test's schemas."""

    style: Style
    schema: str
    dbos_schema: str
    logs: Path
    runs: int = 0
    kills: int = 0

    async def run(
        self,
        kind: Literal["start", "resume", "reconcile"],
        event_id: str,
        *,
        crash_at: CrashPoint | None = None,
        vendor_cannot_look: bool = False,
        worker_id: str = "local",
        clock_offset_minutes: int = 0,
        race: int = 0,
        app_version: str = "test-v1",
        expect_exit: int = 0,
    ) -> list[str]:
        """Run one worker to completion, or until ``crash_at``, where it is killed with SIGKILL.
        Returns its stdout lines."""
        self.runs += 1
        args = ["--style", self.style, "--schema", self.schema, "--dbos-schema", self.dbos_schema]
        if crash_at:
            args += ["--crash-at", crash_at]
        if vendor_cannot_look:
            args.append("--vendor-cannot-look")
        args += ["--worker-id", worker_id, "--clock-offset-minutes", str(clock_offset_minutes)]
        args += ["--app-version", app_version]
        if race:
            args += ["--race", str(race)]
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join(
            p for p in (str(REPO / "tests"), env.get("PYTHONPATH")) if p
        )
        env["PYDANTIC_AI_NO_BANNER"] = "1"
        log = self.logs / f"worker-{self.runs:02d}-{kind}-{worker_id}-{app_version}.stderr"
        with log.open("wb") as stderr:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "support.kill_worker", *args, kind, event_id,
                cwd=REPO, env=env, stdout=asyncio.subprocess.PIPE, stderr=stderr,
            )  # fmt: skip
            lines: list[str] = []
            killed = False
            try:
                async with asyncio.timeout(WORKER_TIMEOUT):
                    assert proc.stdout is not None
                    while raw := await proc.stdout.readline():
                        line = raw.decode().rstrip()
                        lines.append(line)
                        if crash_at and line == f"{CRASH} {crash_at}":
                            os.kill(proc.pid, signal.SIGKILL)  # kill -9
                            killed = True
                            break
                    await proc.wait()
            except TimeoutError:
                proc.kill()
                await proc.wait()
                pytest.fail(f"worker timed out\n{self._report(lines, log)}")
        if crash_at:
            assert killed, f"the worker never reached {crash_at}\n{self._report(lines, log)}"
            assert proc.returncode == -signal.SIGKILL, self._report(lines, log)
            self.kills += 1
        else:
            assert proc.returncode == expect_exit, f"worker failed\n{self._report(lines, log)}"
        return lines

    @staticmethod
    def _report(lines: list[str], log: Path) -> str:
        return "stdout:\n" + "\n".join(lines) + "\nstderr (tail):\n" + log.read_text()[-4000:]


# --- Fixtures ---------------------------------------------------------------------------------


@pytest.fixture
async def dbos_schema(admin: AsyncConn, schema: str) -> AsyncIterator[str]:
    name = f"{schema}_dbos"
    try:
        yield name
    finally:
        await admin.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(name))
        )


@pytest.fixture
async def audit(dsn: str, schema: str, admin: AsyncConn) -> AsyncIterator[PostgresAuditSink]:
    await create_sent_mail_table(admin, schema)  # the durable fake vendor's mailbox
    async with PostgresAuditSink(dsn, schema=schema, role=AUDIT_WRITER) as sink:
        yield sink


@dataclass
class Matter:
    """The test's side of one matter: puts events, plays the owner, inspects the database.
    It never runs a segment itself; the worker processes do."""

    stack: DurableStack
    worker: Worker

    async def start_event(self) -> str:
        return await self.stack.start_event()

    async def approve(self) -> str:
        return await self.stack.decide(Approve())

    async def status(self) -> str:
        return await self.stack.status()

    async def sent(self) -> list[str]:
        assert self.stack.sent_mail is not None
        return await self.stack.sent_mail.sent(SENDS)

    async def send_entry(self) -> LedgerEntry:
        entries = [
            e
            for state in ("SUCCEEDED", "FAILED", "UNKNOWN", "CLAIMED")
            for e in await self.stack.ledger.in_state(state)  # type: ignore[arg-type]
            if e.proposal.tool == SENDS
        ]
        assert len(entries) == 1, entries
        return entries[0]

    async def segment(
        self, kind: Segment, event_id: str, *, crash_at: CrashPoint | None = None, **kw: Any
    ) -> None:
        """Run a segment; if it is to crash, kill the worker there and run it again."""
        await self.worker.run(kind, event_id, crash_at=crash_at, **kw)
        if crash_at:
            lines = await self.worker.run(kind, event_id, **kw)  # the restart
            assert any(line.startswith(DONE) for line in lines)


@pytest.fixture
async def make(
    registry: ToolRegistry,
    dsn: str,
    schema: str,
    dbos_schema: str,
    audit: PostgresAuditSink,
    tmp_path: Path,
) -> AsyncIterator[Any]:
    built: list[DurableStack] = []

    def build(style: Style) -> Matter:
        stack = DurableStack(
            registry=registry,
            style=style,
            database_url=dsn,
            audit_schema=schema,
            dbos_schema=dbos_schema,
            audit=audit,
            world_data=first_contact_world(),
            stores="postgres",
            durable_vendor=True,
        )
        built.append(stack)
        return Matter(stack, Worker(style, schema, dbos_schema, tmp_path))

    try:
        yield build
    finally:
        for stack in built:
            await stack.close()


async def workflow_statuses(admin: AsyncConn, dbos_schema: str, *ids: str) -> list[str]:
    cur = await admin.execute(
        sql.SQL("SELECT status FROM {}.workflow_status WHERE workflow_uuid = ANY(%s)").format(
            sql.Identifier(dbos_schema)
        ),
        (list(ids),),
    )
    return [row[0] for row in await cur.fetchall()]


async def workflow_versions(admin: AsyncConn, dbos_schema: str, *ids: str) -> list[tuple[str, str]]:
    """(status, application version) of each workflow, in the order given."""
    cur = await admin.execute(
        sql.SQL(
            "SELECT workflow_uuid, status, application_version FROM {}.workflow_status"
            " WHERE workflow_uuid = ANY(%s)"
        ).format(sql.Identifier(dbos_schema)),
        (list(ids),),
    )
    found = {row[0]: (row[1], row[2]) for row in await cur.fetchall()}
    return [found[i] for i in ids]


async def run_matter(
    m: Matter, *, crash_at: CrashPoint | None = None, crash_in: Segment = "resume"
) -> tuple[str, str]:
    start = await m.start_event()
    await m.segment("start", start, crash_at=crash_at if crash_in == "start" else None)
    assert await m.status() == "awaiting_approval"
    assert await m.sent() == []
    approval = await m.approve()
    await m.segment("resume", approval, crash_at=crash_at if crash_in == "resume" else None)
    return start, approval


# --- Tests ------------------------------------------------------------------------------------


@pytest.mark.parametrize("style", STYLES)
async def test_matter_completes_across_worker_processes(
    make: Any, admin: AsyncConn, dbos_schema: str, style: Style
) -> None:
    """No crash: each segment in its own process, all state through Postgres."""
    m = make(style)
    start, approval = await run_matter(m)
    assert m.worker.runs == 2 and m.worker.kills == 0
    assert await m.status() == "completed"
    entry = await m.send_entry()
    assert entry.state == "SUCCEEDED"
    assert await m.sent() == [entry.action_id]
    assert await workflow_statuses(admin, dbos_schema, start, approval) == ["SUCCESS"] * 2
    assert (await verify_chain(admin)).ok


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
async def test_e13_kill_9_recovery(
    make: Any,
    admin: AsyncConn,
    dbos_schema: str,
    style: Style,
    point: CrashPoint,
    segment: Segment,
) -> None:
    m = make(style)
    start, approval = await run_matter(m, crash_at=point, crash_in=segment)

    assert m.worker.kills == 1 and m.worker.runs == 3  # two segments, one killed and rerun
    assert await m.status() == "completed"
    assert await workflow_statuses(admin, dbos_schema, start, approval) == ["SUCCESS"] * 2

    # One confirmed send, and the vendor sent exactly one message.
    entry = await m.send_entry()
    assert entry.state == "SUCCEEDED"
    assert await m.sent() == [entry.action_id]

    # The audit trail is intact and identical to a run without a crash: one decision before
    # and one after the approval, one dispatch, one outcome.
    assert (await verify_chain(admin)).ok
    trail = await read_entries(admin, action_id=entry.action_id)
    assert [e.entry.kind for e in trail] == [
        "decision",
        "approval",
        "decision",
        "dispatch",
        "outcome",
    ]
    outcomes = [e.entry.payload for e in trail if e.entry.kind == "outcome"]
    assert [o["state"] for o in outcomes] == ["SUCCEEDED"]
    # Killed between the send and the ledger commit: settled by asking the vendor, not resent.
    assert outcomes[0]["reconciled"] is (point in {"after_send", "before_ledger_commit"})


# Kills inside the gate, around the owner's approval (DBOS GO condition 2). For each: the
# decisions recorded for the send, and which of the allows was a recovered re-issue.
GATE_CASES: dict[CrashPoint, tuple[list[str], list[bool]]] = {
    # Permit saved, killed before DBOS recorded the decision: the same permit is returned.
    "inside_gate_step": (["ask", "allow"], [False]),
    # Approval spent, killed before the decision was audited: issued again, recorded once.
    "after_approval_spent": (["ask", "allow"], [True]),
    # Decision audited, killed before the permit was saved: issued again under the same ID.
    "before_permit_saved": (["ask", "allow", "allow"], [False, True]),
}
GATE_IDS = [(style, point) for style in STYLES for point in GATE_CASES]


@pytest.mark.parametrize(("style", "point"), GATE_IDS, ids=[f"{s}-{p}" for s, p in GATE_IDS])
async def test_kill_inside_the_gate_does_not_ask_the_owner_again(
    make: Any, admin: AsyncConn, dbos_schema: str, style: Style, point: CrashPoint
) -> None:
    """The worker is killed while the gate turns the owner's approval into a permit. The next
    worker finds the approval already spent for that permit and finishes with it: one approval,
    one permit, one send."""
    m = make(style)
    start, approval = await run_matter(m, crash_at=point)

    assert m.worker.kills == 1 and m.worker.runs == 3
    assert await m.status() == "completed"  # one approval was enough
    assert await workflow_statuses(admin, dbos_schema, start, approval) == ["SUCCESS"] * 2
    entry = await m.send_entry()
    assert entry.state == "SUCCEEDED"
    assert await m.sent() == [entry.action_id]

    assert (await verify_chain(admin)).ok
    decisions, recovered = GATE_CASES[point]
    trail = await read_entries(admin, action_id=entry.action_id)
    sent = [e.entry.payload for e in trail if e.entry.kind == "decision"]
    assert [d["verdict"] for d in sent] == decisions
    allows = [d for d in sent if d["verdict"] == "allow"]
    assert [d.get("recovered", False) for d in allows] == recovered
    assert len({d["permit_id"] for d in allows}) == 1  # one permit, however often it was issued
    assert [e.entry.kind for e in trail].count("approval") == 1  # the owner was asked once


@pytest.mark.parametrize("style", STYLES)
async def test_kill_after_send_with_vendor_search_down_stays_unknown(
    make: Any, admin: AsyncConn, style: Style
) -> None:
    """Killed after the send; the new worker cannot ask the vendor. The matter completes with the
    send UNKNOWN, awaiting reconciliation, and nothing resent. Later, a fresh worker with the
    vendor's search back confirms the one send."""
    m = make(style)
    start = await m.start_event()
    await m.segment("start", start)
    approval = await m.approve()
    await m.segment("resume", approval, crash_at="after_send", vendor_cannot_look=True)

    assert await m.status() == "completed"
    entry = await m.send_entry()
    assert entry.state == "UNKNOWN"
    assert entry.result is not None and entry.result.data["code"] == "awaiting_reconciliation"
    assert await m.sent() == [entry.action_id]

    lines = await m.worker.run("reconcile", entry.action_id)
    assert f"{RECONCILED} SUCCEEDED local" in lines
    assert (await m.send_entry()).state == "SUCCEEDED"
    assert await m.sent() == [entry.action_id]  # confirmed, not resent
    assert (await verify_chain(admin)).ok


# --- Several workers (DBOS GO condition 4) ----------------------------------------------------


@pytest.mark.parametrize("style", STYLES)
async def test_two_workers_race_on_an_orphaned_claim(
    make: Any, admin: AsyncConn, schema: str, dbos_schema: str, style: Style
) -> None:
    """Worker A is killed between the send and the ledger commit, leaving the send CLAIMED under
    its lease. Workers B and C, each its own process, try to reconcile it:

    * while A's lease is live, both back off and leave it alone (A may still be sending);
    * once it has expired, they race on the same fencing token: exactly one takes it over and
      confirms the send with the vendor; the other backs off.

    A then restarts. DBOS recovers its segment, which finds the outcome recorded and completes.
    """
    m = make(style)
    start = await m.start_event()
    await m.worker.run("start", start, worker_id="worker-a")
    approval = await m.approve()
    await m.worker.run("resume", approval, crash_at="after_send", worker_id="worker-a")
    orphan = await m.send_entry()
    assert (orphan.state, orphan.claimed_by) == ("CLAIMED", "worker-a")
    assert await m.sent() == [orphan.action_id]  # the send happened; the ledger never heard

    # A's lease is live: B and C back off.
    early = await asyncio.gather(
        *(
            m.worker.run("reconcile", orphan.action_id, worker_id=w)
            for w in ("worker-b", "worker-c")
        )
    )
    for lines in early:
        assert f"{RECONCILED} CLAIMED worker-a" in lines
        assert not any(line.startswith(TAKE_OVER) for line in lines)  # never tried
    assert await m.send_entry() == orphan

    # Six minutes on, the lease has expired. Both read the orphan, then race to take it over.
    await admin.execute(
        sql.SQL("CREATE TABLE {} (worker text)").format(sql.Identifier(schema, "race_barrier"))
    )
    raced = await asyncio.gather(
        *(
            m.worker.run("reconcile", orphan.action_id, worker_id=w, clock_offset_minutes=6, race=2)
            for w in ("worker-b", "worker-c")
        )
    )
    verdicts = [next(line for line in lines if line.startswith(TAKE_OVER)) for lines in raced]
    assert sorted(verdicts) == [f"{TAKE_OVER} lost", f"{TAKE_OVER} won"]
    winner = ("worker-b", "worker-c")[verdicts.index(f"{TAKE_OVER} won")]
    entry = await m.send_entry()
    assert (entry.state, entry.claimed_by) == ("SUCCEEDED", winner)
    assert entry.token != orphan.token  # A is fenced out
    assert await m.sent() == [entry.action_id]  # confirmed, not resent

    # A restarts: DBOS recovers its segment, which finds the outcome and completes the matter.
    lines = await m.worker.run("resume", approval, worker_id="worker-a")
    assert any(line.startswith(DONE) for line in lines)
    assert await m.status() == "completed"
    assert await workflow_statuses(admin, dbos_schema, start, approval) == ["SUCCESS"] * 2
    assert await m.sent() == [entry.action_id]

    assert (await verify_chain(admin)).ok
    trail = await read_entries(admin, action_id=entry.action_id)
    assert [e.entry.kind for e in trail] == [
        "decision",
        "approval",
        "decision",
        "dispatch",
        "outcome",
    ]
    outcome = trail[-1].entry.payload
    assert outcome["state"] == "SUCCEEDED" and outcome["reconciled"] is True  # one reconciler


# --- Deploys (DBOS GO condition 5) ------------------------------------------------------------

V1, V2 = "test-v1", "test-v2"
NO_CRASH_TRAIL = ["decision", "approval", "decision", "dispatch", "outcome"]


@pytest.mark.parametrize("style", STYLES)
async def test_an_approval_wait_spans_a_deploy(
    make: Any, admin: AsyncConn, dbos_schema: str, style: Style
) -> None:
    """Start on v1 and stop for the owner's approval; deploy v2; approve. A segment ends on ask,
    so the wait holds no workflow open: the drain finds nothing, and v2 runs the approval's
    segment from the checkpoint v1 wrote."""
    m = make(style)
    start = await m.start_event()
    await m.worker.run("start", start, app_version=V1)
    assert await m.status() == "awaiting_approval"

    # The drain before the deploy: nothing PENDING, nothing stranded.
    lines = await m.worker.run("drain", "-", app_version=V1)
    assert f"{DRAINED} -" in lines and f"{STRANDED} -" in lines

    approval = await m.approve()
    lines = await m.worker.run("resume", approval, app_version=V2)  # the new release
    assert any(line.startswith(DONE) for line in lines)
    assert await m.status() == "completed"
    assert await workflow_versions(admin, dbos_schema, start, approval) == [
        ("SUCCESS", V1),
        ("SUCCESS", V2),
    ]
    entry = await m.send_entry()
    assert entry.state == "SUCCEEDED" and await m.sent() == [entry.action_id]
    assert (await verify_chain(admin)).ok
    trail = await read_entries(admin, action_id=entry.action_id)
    assert [e.entry.kind for e in trail] == NO_CRASH_TRAIL


@pytest.mark.parametrize("style", STYLES)
async def test_a_segment_stranded_by_a_crash_is_drained_by_its_own_version(
    make: Any, admin: AsyncConn, dbos_schema: str, style: Style
) -> None:
    """A v1 worker is killed mid-segment, after the send, and v2 is deployed before it restarts.
    DBOS recovers a workflow only in a worker of its own version, so:

    * v2, given the approval event again, refuses it at once (no wait, nothing resent);
    * v2's drain reports it stranded under v1;
    * a v1 worker's drain recovers it: the send is confirmed with the vendor, the matter
      completes;
    * v2, given the event once more, finds the finished segment and does nothing.
    """
    m = make(style)
    start = await m.start_event()
    await m.worker.run("start", start, app_version=V1)
    approval = await m.approve()
    await m.worker.run("resume", approval, crash_at="after_send", app_version=V1)
    assert await workflow_versions(admin, dbos_schema, approval) == [("PENDING", V1)]
    orphan = await m.send_entry()
    assert orphan.state == "CLAIMED" and await m.sent() == [orphan.action_id]

    # Deployed v2 too early: the stranded segment is refused, not waited on or re-run.
    lines = await m.worker.run("resume", approval, app_version=V2, expect_exit=ELSEWHERE_EXIT)
    assert f"{ELSEWHERE} {V1}" in lines
    lines = await m.worker.run("drain", "-", app_version=V2)
    assert f"{DRAINED} -" in lines and f"{STRANDED} {approval}@{V1}" in lines
    assert await m.send_entry() == orphan and await m.sent() == [orphan.action_id]

    # The drain: a v1 worker recovers its own segment and finishes it.
    lines = await m.worker.run("drain", "-", app_version=V1)
    assert f"{DRAINED} -" in lines and f"{STRANDED} -" in lines
    assert await workflow_versions(admin, dbos_schema, start, approval) == [
        ("SUCCESS", V1),
        ("SUCCESS", V1),
    ]
    assert await m.status() == "completed"
    entry = await m.send_entry()
    assert entry.state == "SUCCEEDED" and await m.sent() == [entry.action_id]

    # The event redelivered to v2: the finished segment is returned, nothing runs.
    lines = await m.worker.run("resume", approval, app_version=V2)
    assert any(line.startswith(DONE) for line in lines)
    assert await m.sent() == [entry.action_id]

    assert (await verify_chain(admin)).ok
    trail = await read_entries(admin, action_id=entry.action_id)
    assert [e.entry.kind for e in trail] == NO_CRASH_TRAIL
    assert trail[-1].entry.payload["reconciled"] is True
