"""The governed stack on DBOS and Postgres, with crash injection (T9, E13).

``DurableStack`` holds what outlives a process: the vendor (the fake world and its connectors),
the action ledger, the authorisation store, events, checkpoints, the Postgres audit log and the
DBOS system tables. ``boot()`` builds a process on top of it: gate, executor, agents, runners and
a launched DBOS. ``crash()`` throws the process away mid-segment; ``boot()`` again is the restart,
and DBOS recovers the interrupted segment as it launches.

``stores`` chooses the ledger, authorisation store, events and checkpoints:

* ``"memory"``: the Phase 1 in-memory stores. They survive the simulated crash only because the
  test keeps them.
* ``"postgres"``: the Phase 2 Postgres stores (P2-1), in the test's schema. Each component gets
  its own store instance under its own database role (migration 0002), as in a deployment
  (``worker.RuntimeStores``).

``durable_vendor=True`` (Postgres only) records the fake Gmail's sent mail in Postgres
(``support.vendor``), so a send outlives the process. The kill tests (``support.kill_worker``)
build this same stack inside a real worker process and kill it with SIGKILL.

Here, a crash is simulated in-process. At the chosen point the code blocks; the test then cancels the
segment's task. Cancellation unwinds without anything being recorded, so DBOS leaves the workflow
``PENDING`` with only the steps that finished before the crash, as it would if the process died.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Literal, NoReturn

from dbos import DBOS
from pydantic import BaseModel
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sme_agent_framework.applications.credit_control.workflow import CreditControlWorkflow
from sme_agent_framework.approvals.service import ApprovalService
from sme_agent_framework.audit.postgres import PostgresAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.fakes import fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import Configuration
from sme_agent_framework.core.interfaces import Connector
from sme_agent_framework.core.models import GateDecision, ProposedAction, ToolResult
from sme_agent_framework.execution.executor import GovernedToolExecutor
from sme_agent_framework.execution.idempotency import ActionLedger, LedgerEntry, LedgerState
from sme_agent_framework.gate.authorisation import ApprovalRecord, AuthorisationStore, Permit
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.persistence.dbos_adapter import (
    DBOSDurable,
    SegmentWorkflows,
    dbos_config,
    durability,
)
from sme_agent_framework.runner.durable import STEP_EVENT, STEP_GATE, STEP_SAVE
from sme_agent_framework.runner.events import Decision, StartEvent
from sme_agent_framework.runner.pydantic_runner import PydanticRunner, build_agent
from sme_agent_framework.runner.workflow import FixedWorkflowRunner, WorkflowAgent
from sme_agent_framework.worker import RuntimeStores
from support.harness import MONDAY_10, OWNER, PRICE, WORLD, Judge, Script, configuration, email
from support.vendor import DurableGmail, SentMailLog

Style = Literal["agent_loop", "fixed_workflow"]
Stores = Literal["memory", "postgres"]
# The note's four points, plus one more: inside the gate step, after the gate has decided (and
# spent the approval) but before DBOS has recorded the decision.
CrashPoint = Literal[
    "before_model_call",
    "after_gate_decision",
    "after_send",
    "before_ledger_commit",
    "inside_gate_step",
    # Inside the gate, around the approval (DBOS GO condition 2): the approval spent but the
    # decision not yet audited; the decision audited but the permit not yet saved.
    "after_approval_spent",
    "before_permit_saved",
    # Inside the runner's own steps (DBOS GO condition 3): the event taken, or the checkpoint
    # saved, but the step not yet recorded by DBOS.
    "inside_event_step",
    "inside_save_step",
]
AUDIT_WRITER = "sme_audit_writer"


# --- The matter --------------------------------------------------------------------------------
# E4 in every recovery test: a first-contact reminder for unpaid INV-2041. The first segment ends
# on ask; the owner approves; the approval event starts a second segment, which sends.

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


def first_contact_world() -> dict[str, Any]:
    """The note's world with no known contacts: accounts@buyer.ie is a first contact, so ask."""
    world = copy.deepcopy(WORLD)
    world["gmail"]["known_contacts"] = []
    return world


# --- Crash injection --------------------------------------------------------------------------


@dataclass
class CrashPlan:
    """Where to crash. Fires once, and only after ``arm()``, so a test chooses the segment."""

    point: CrashPoint
    active: bool = False
    fired: bool = False
    hit: asyncio.Event = field(default_factory=asyncio.Event)

    def arm(self) -> None:
        self.active = True

    def due(self, point: CrashPoint) -> bool:
        return self.active and not self.fired and self.point == point

    async def crash(self) -> NoReturn:
        """The process stops here. The test cancels the task that is waiting."""
        self.fired = True
        self.hit.set()
        await asyncio.Event().wait()
        raise AssertionError("unreachable: the crashed task is cancelled")


# Steps that crash once their work is done, before DBOS records them (GO condition 3).
INSIDE_STEP: dict[str, CrashPoint] = {
    STEP_EVENT: "inside_event_step",
    STEP_SAVE: "inside_save_step",
}


class CrashingDurable:
    """``DBOSDurable`` that crashes just after a gate step allowing an action is recorded, or
    inside an event or checkpoint step, after the store has done the work but before DBOS records
    the step."""

    def __init__(self, plan: CrashPlan | None):
        self._inner = DBOSDurable()
        self._plan = plan

    @property
    def run_id(self) -> str | None:
        return self._inner.run_id

    async def step[T](self, name: str, fn: Callable[[], Awaitable[T]]) -> T:
        plan, point = self._plan, INSIDE_STEP.get(name)

        async def run() -> T:
            result = await fn()
            if plan is not None and point is not None and plan.due(point):
                await plan.crash()
            return result

        result = await self._inner.step(name, run)
        if (
            self._plan is not None
            and name == STEP_GATE
            and isinstance(result, GateDecision)
            and result.verdict == "allow"
            and self._plan.due("after_gate_decision")
        ):
            await self._plan.crash()
        return result


class CrashingStore:
    """The gate's authorisation store, crashing inside the gate: just after an approval is spent,
    or just before a permit is saved. Everything else passes straight through."""

    def __init__(self, inner: AuthorisationStore, plan: CrashPlan | None):
        self.inner = inner
        self._plan = plan

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def consume_approval(
        self, action_id: str, digest: str, now: datetime, *, permit_id: str | None = None
    ) -> ApprovalRecord | None:
        approval = await self.inner.consume_approval(action_id, digest, now, permit_id=permit_id)
        if approval is not None and self._plan and self._plan.due("after_approval_spent"):
            await self._plan.crash()
        return approval

    async def save_permit(self, permit: Permit) -> None:
        if self._plan and self._plan.due("before_permit_saved"):
            await self._plan.crash()
        await self.inner.save_permit(permit)


class CrashingGate:
    """The gate, crashing after it has allowed an action, inside the gate's DBOS step."""

    def __init__(self, inner: SMEGate, plan: CrashPlan | None):
        self._inner = inner
        self._plan = plan

    async def evaluate(self, p: ProposedAction) -> GateDecision:
        decision = await self._inner.evaluate(p)
        if (
            self._plan is not None
            and decision.verdict == "allow"
            and self._plan.due("inside_gate_step")
        ):
            await self._plan.crash()
        return decision


class CrashingVendor:
    """The fake Gmail connector, crashing after a send has taken effect. ``can_look=False`` makes
    the vendor's search unavailable, so a reconciliation cannot settle the outcome."""

    def __init__(self, inner: Any, plan: CrashPlan | None, *, can_look: bool = True):
        self.name = inner.name
        self._inner = inner
        self._plan = plan
        self._can_look = can_look

    async def invoke(self, action: str, args: BaseModel, *, idempotency_key: str) -> ToolResult:
        result = await self._inner.invoke(action, args, idempotency_key=idempotency_key)
        if self._plan is not None and action == "send_reminder" and self._plan.due("after_send"):
            await self._plan.crash()
        return result

    async def find_effect(self, action: str, idempotency_key: str) -> ToolResult | None:
        if not self._can_look:
            raise ConnectionError("the vendor's search is unavailable")
        found: ToolResult | None = await self._inner.find_effect(action, idempotency_key)  # type: ignore[attr-defined]
        return found


class CrashableLedger:
    """A ledger (either backend), crashing just before a dispatched action's outcome is
    committed. Everything else passes straight through."""

    def __init__(self, inner: ActionLedger):
        self.inner = inner
        self.plan: CrashPlan | None = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def transition(
        self,
        action_id: str,
        *,
        expected: LedgerState,
        new: LedgerState,
        token: int,
        now: datetime,
        result: ToolResult | None = None,
    ) -> LedgerEntry:
        if (
            self.plan is not None
            and expected == "CLAIMED"
            and new in {"SUCCEEDED", "FAILED", "UNKNOWN"}
            and self.plan.due("before_ledger_commit")
        ):
            await self.plan.crash()
        return await self.inner.transition(
            action_id, expected=expected, new=new, token=token, now=now, result=result
        )


def crashing_model(
    fn: Callable[[list[ModelMessage], AgentInfo], ModelResponse], plan: CrashPlan | None
) -> FunctionModel:
    async def call(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        if plan is not None and plan.due("before_model_call"):
            await plan.crash()
        return fn(messages, info)

    return FunctionModel(call)


# --- The stack --------------------------------------------------------------------------------


@dataclass
class Process:
    segments: SegmentWorkflows
    executor: GovernedToolExecutor
    plan: CrashPlan | None


@dataclass
class DurableStack:
    registry: ToolRegistry
    style: Style
    database_url: str
    audit_schema: str
    dbos_schema: str
    audit: PostgresAuditSink
    world_data: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(WORLD))
    now: datetime = MONDAY_10
    can_look: bool = True  # whether the vendor's search works during reconciliation
    stores: Stores = "memory"
    durable_vendor: bool = False
    # The worker (GO condition 4): the executor's lease holder and DBOS's executor_id, so a
    # restarted worker recovers its own segments and reconciles its own claims at once.
    worker_id: str = "local"
    clock_offset: timedelta = timedelta(0)  # this worker's clock, relative to the matter's
    application_version: str = "test-v1"  # the release this worker runs (GO condition 5)
    boots: int = 0

    def __post_init__(self) -> None:
        if self.stores == "memory":
            self.runtime = RuntimeStores.in_memory()
        else:
            self.runtime = RuntimeStores.postgres(self.database_url, schema=self.audit_schema)
        r = self.runtime
        self.gate_store = r.gate
        self.executor_store = r.executor
        self.approvals_store = r.approvals
        self.ledger = CrashableLedger(r.ledger)
        self.intake_events = r.intake_events
        self.approval_events = r.approval_events
        self.events = r.events
        self.state = r.state
        self.wf_state = r.wf_state
        self.config: Configuration = configuration(self.registry, style=self.style)
        self.world = World.from_scenario(copy.deepcopy(self.world_data))
        self.facts = FakeFactsProvider(self.world)
        self.vendor = fake_connectors(self.world, lambda: self.now)  # outlives every process
        self.sent_mail: SentMailLog | None = None
        self.gmail: Any = self.vendor["gmail"]
        if self.durable_vendor:
            if self.stores != "postgres":
                raise ValueError("durable_vendor needs the Postgres stores")
            self.sent_mail = SentMailLog(self.database_url, schema=self.audit_schema)
            self.gmail = DurableGmail(self.vendor["gmail"], self.sent_mail)  # type: ignore[arg-type]
        self.approvals = ApprovalService(
            registry=self.registry,
            config_source=self.config_for,
            store=self.approvals_store,
            events=self.approval_events,
            audit=self.audit,
            clock=lambda: self.now,
        )

    async def close(self) -> None:
        await self.runtime.close()
        if self.sent_mail is not None:
            await self.sent_mail.close()

    def config_for(self, agent_id: str) -> Configuration | None:
        return self.config if agent_id == "credit_control" else None

    def set_config(self, **agent_fields: Any) -> None:
        self.config = replace(self.config, agent=self.config.agent.model_copy(update=agent_fields))

    # Processes

    def boot(self, model: Script | Judge, plan: CrashPlan | None = None) -> Process:
        """Build a process and launch DBOS, which recovers any segment left pending."""
        self.boots += 1
        self.ledger.plan = plan
        connectors: dict[str, Connector] = dict(self.vendor)
        connectors["gmail"] = CrashingVendor(self.gmail, plan, can_look=self.can_look)
        common: dict[str, Any] = {
            "registry": self.registry,
            "config_source": self.config_for,
            "audit": self.audit,
            "clock": lambda: self.now,
        }
        gate_store = CrashingStore(self.gate_store, plan)
        gate = CrashingGate(SMEGate(**common, store=gate_store, facts=self.facts), plan)
        executor = GovernedToolExecutor(
            **common | {"clock": lambda: self.now + self.clock_offset},
            store=self.executor_store,
            facts=self.facts,
            connectors=connectors,
            ledger=self.ledger,
            worker_id=self.worker_id,
        )
        shared: dict[str, Any] = {
            "registry": self.registry,
            "gate": gate,
            "executor": executor,
            "config_source": self.config_for,
            "events": self.events,
            "clock": lambda: self.now,
            "price": PRICE,
            "durable": CrashingDurable(plan),
        }
        runner: PydanticRunner | FixedWorkflowRunner
        if self.style == "agent_loop":
            assert isinstance(model, Script)
            agent = build_agent(
                self.config,
                self.registry,
                crashing_model(model, plan),
                durability=[durability()],
            )
            runner = PydanticRunner(agents={"credit_control": agent}, state=self.state, **shared)
        else:
            assert isinstance(model, Judge)
            judge = WorkflowAgent(
                CreditControlWorkflow(), crashing_model(model, plan), durability=[durability()]
            )
            runner = FixedWorkflowRunner(
                workflows={"credit_control": judge}, state=self.wf_state, **shared
            )
        segments = SegmentWorkflows(self.style, runner)
        DBOS(
            config=dbos_config(
                database_url=self.database_url,
                schema=self.dbos_schema,
                executor_id=self.worker_id,
                application_version=self.application_version,
            )
        )
        DBOS.launch()
        return Process(segments=segments, executor=executor, plan=plan)

    @staticmethod
    def shutdown() -> None:
        DBOS.destroy(destroy_registry=True)

    async def run_until_crash(
        self, process: Process, kind: Literal["start", "resume"], event_id: str
    ) -> bool:
        """Run a segment. Returns True if it crashed (the process is then shut down)."""
        task = asyncio.create_task(process.segments.run(kind, event_id))
        if process.plan is None:
            await task
            return False
        crashed = asyncio.create_task(process.plan.hit.wait())
        done, _ = await asyncio.wait({task, crashed}, return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            crashed.cancel()
            await task  # raises if the segment failed
            return False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        self.shutdown()
        return True

    # Events

    async def start_event(self, thread: str = "thread-1") -> str:
        return await self.intake_events.put(
            StartEvent(
                event_id=f"evt-{thread}",
                thread_id=thread,
                client_id="demo-client",
                agent_id="credit_control",
                actor_id="credit_control",
                prompt="Chase INV-2041.",
                email=email() if self.style == "fixed_workflow" else None,
            )
        )

    async def decide(self, decision: Decision, thread: str = "thread-1") -> str:
        if self.style == "agent_loop":
            cp = await self.state.get(thread)
            assert cp is not None and len(cp.pending) == 1
            action_id = cp.pending[0].action_id
        else:
            wf = await self.wf_state.get(thread)
            assert wf is not None and wf.pending is not None
            action_id = wf.pending.action_id
        return await self.approvals.decide(
            thread_id=thread, action_id=action_id, reviewer=OWNER, decision=decision
        )

    async def status(self, thread: str = "thread-1") -> str:
        cp = await (self.state if self.style == "agent_loop" else self.wf_state).get(thread)
        assert cp is not None
        return cp.status
