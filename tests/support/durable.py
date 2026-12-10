"""The governed stack on DBOS and Postgres, with crash injection (T9, E13).

``DurableStack`` holds what outlives a process: the vendor (the fake world and its connectors),
the action ledger, the authorisation store, events, checkpoints, the Postgres audit log and the
DBOS system tables. ``boot()`` builds a process on top of it: gate, executor, agents, runners and
a launched DBOS. ``crash()`` throws the process away mid-segment; ``boot()`` again is the restart,
and DBOS recovers the interrupted segment as it launches.

In Phase 1 the ledger, authorisation store, events and checkpoints are the in-memory stores. Here
they stand in for the framework's Postgres stores: they survive the simulated crash because the
test keeps them, not because they are durable. Phase 2 needs them in Postgres for a real restart.

A crash is simulated in-process. At the chosen point the code blocks; the test then cancels the
segment's task. Cancellation unwinds without anything being recorded, so DBOS leaves the workflow
``PENDING`` with only the steps that finished before the crash, as it would if the process died.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Literal, NoReturn

from dbos import DBOS
from pydantic import BaseModel
from pydantic_ai.messages import ModelMessage, ModelResponse
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sme_agent_framework.applications.credit_control.workflow import CreditControlWorkflow
from sme_agent_framework.approvals.service import ApprovalService
from sme_agent_framework.audit.postgres import PostgresAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.fakes import FakeConnector, fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import Configuration
from sme_agent_framework.core.interfaces import Connector
from sme_agent_framework.core.models import GateDecision, ProposedAction, ToolResult
from sme_agent_framework.execution.executor import GovernedToolExecutor
from sme_agent_framework.execution.idempotency import (
    InMemoryActionLedger,
    LedgerEntry,
    LedgerState,
)
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.persistence.dbos_adapter import (
    DBOSDurable,
    SegmentWorkflows,
    dbos_config,
    durability,
)
from sme_agent_framework.persistence.state import (
    InMemoryThreadStateStore,
    InMemoryWorkflowStateStore,
)
from sme_agent_framework.runner.durable import STEP_GATE
from sme_agent_framework.runner.events import Decision, InMemoryEventStore, StartEvent
from sme_agent_framework.runner.pydantic_runner import PydanticRunner, build_agent
from sme_agent_framework.runner.workflow import FixedWorkflowRunner, WorkflowAgent
from support.harness import MONDAY_10, OWNER, PRICE, WORLD, Judge, Script, configuration, email

Style = Literal["agent_loop", "fixed_workflow"]
# The note's four points, plus one more: inside the gate step, after the gate has decided (and
# spent the approval) but before DBOS has recorded the decision.
CrashPoint = Literal[
    "before_model_call",
    "after_gate_decision",
    "after_send",
    "before_ledger_commit",
    "inside_gate_step",
]
AUDIT_WRITER = "sme_audit_writer"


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


class CrashingDurable:
    """``DBOSDurable`` that crashes just after a gate step allowing an action is recorded."""

    def __init__(self, plan: CrashPlan | None):
        self._inner = DBOSDurable()
        self._plan = plan

    async def step[T](self, name: str, fn: Callable[[], Awaitable[T]]) -> T:
        result = await self._inner.step(name, fn)
        if (
            self._plan is not None
            and name == STEP_GATE
            and isinstance(result, GateDecision)
            and result.verdict == "allow"
            and self._plan.due("after_gate_decision")
        ):
            await self._plan.crash()
        return result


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

    def __init__(self, inner: FakeConnector, plan: CrashPlan | None, *, can_look: bool = True):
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


class CrashableLedger(InMemoryActionLedger):
    """The ledger, crashing just before a dispatched action's outcome is committed."""

    plan: CrashPlan | None = None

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
        return await super().transition(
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
    store: InMemoryAuthorisationStore = field(default_factory=InMemoryAuthorisationStore)
    ledger: CrashableLedger = field(default_factory=CrashableLedger)
    events: InMemoryEventStore = field(default_factory=InMemoryEventStore)
    state: InMemoryThreadStateStore = field(default_factory=InMemoryThreadStateStore)
    wf_state: InMemoryWorkflowStateStore = field(default_factory=InMemoryWorkflowStateStore)
    boots: int = 0

    def __post_init__(self) -> None:
        self.config: Configuration = configuration(self.registry, style=self.style)
        self.world = World.from_scenario(copy.deepcopy(self.world_data))
        self.facts = FakeFactsProvider(self.world)
        self.vendor = fake_connectors(self.world, lambda: self.now)  # outlives every process
        self.approvals = ApprovalService(
            registry=self.registry,
            config_source=self.config_for,
            store=self.store,
            events=self.events,
            audit=self.audit,
            clock=lambda: self.now,
        )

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
        connectors["gmail"] = CrashingVendor(self.vendor["gmail"], plan, can_look=self.can_look)
        common: dict[str, Any] = {
            "registry": self.registry,
            "config_source": self.config_for,
            "store": self.store,
            "audit": self.audit,
            "clock": lambda: self.now,
        }
        gate = CrashingGate(SMEGate(**common, facts=self.facts), plan)
        executor = GovernedToolExecutor(
            **common, facts=self.facts, connectors=connectors, ledger=self.ledger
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
        DBOS(config=dbos_config(database_url=self.database_url, schema=self.dbos_schema))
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
        return await self.events.put(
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
