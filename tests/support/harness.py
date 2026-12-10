"""A governed in-memory stack for runner tests: fake world, gate, executor, approval service,
events and state, with scripted models for both workflow styles (T7, T8)."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic_ai import Agent
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    RetryPromptPart,
    TextPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sme_agent_framework.applications import credit_control
from sme_agent_framework.approvals.service import ApprovalService
from sme_agent_framework.audit.sink import InMemoryAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry, runtime_name
from sme_agent_framework.connectors.fakes import FakeConnector, fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import Configuration, load_configuration
from sme_agent_framework.execution.executor import GovernedToolExecutor
from sme_agent_framework.execution.idempotency import InMemoryActionLedger
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.persistence.state import (
    InMemoryThreadStateStore,
    InMemoryWorkflowStateStore,
    ThreadCheckpoint,
    WorkflowCheckpoint,
)
from sme_agent_framework.runner.deps import ModelPrice, RunDeps
from sme_agent_framework.runner.events import (
    Decision,
    InboundEmail,
    InMemoryEventStore,
    StartEvent,
)
from sme_agent_framework.runner.pydantic_runner import PydanticRunner, build_agent
from sme_agent_framework.runner.workflow import FixedWorkflowRunner, Workflow, WorkflowAgent

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"
MONDAY_10 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)
OWNER = "owner@client.ie"
PRICE = ModelPrice(Decimal(3), Decimal(15), version="test-prices-1")

INVOICE: dict[str, Any] = {
    "id": "INV-2041",
    "contact": "Buyer Ltd",
    "contact_email": "accounts@buyer.ie",
    "amount": "1840.00",
    "balance": "1840.00",
    "currency": "EUR",
    "status": "AUTHORISED",
    "due_date": "2026-11-01",
}

# INV-2041 unpaid.
WORLD: dict[str, Any] = {
    "xero": {"invoices": [INVOICE], "payments": []},
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}

# The note's world (Section 4): INV-2041 has a payment in full recorded against it.
NOTE_WORLD: dict[str, Any] = {
    "xero": {
        "invoices": [INVOICE],
        "payments": [{"invoice": "INV-2041", "amount": "1840.00", "date": "2026-11-18"}],
    },
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}

FIND = {"invoice_id": "INV-2041"}


def reminder(to: str = "accounts@buyer.ie", body: str = "Reminder.") -> dict[str, str]:
    return {"invoice_id": "INV-2041", "to": to, "subject": "INV-2041", "body": body}


def payment(amount: str) -> dict[str, str]:
    return {
        "payee": "Supplier Ltd",
        "iban": "IE29AIBK93115212345678",
        "amount": amount,
        "currency": "EUR",
        "reference": "",
    }


def email(
    sender: str = "accounts@buyer.ie",
    subject: str = "INV-2041",
    body: str = "Hi, what is the balance on INV-2041?",
) -> InboundEmail:
    return InboundEmail(message_id="msg-in-1", sender=sender, subject=subject, body=body)


def configuration(
    registry: ToolRegistry, *, style: str = "agent_loop", with_bank: bool = True
) -> Configuration:
    """The example configuration, enabled, in the given style, with ``bank.pay`` allowed (D15)."""
    loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
    tools = [*loaded.agent.tools, "bank.pay"] if with_bank else loaded.agent.tools
    agent = loaded.agent.model_copy(update={"enabled": True, "tools": tools, "style": style})
    return replace(loaded, agent=agent)


# --- Scripted models -------------------------------------------------------------------------

Call = tuple[str, dict[str, Any], str]  # canonical tool name, arguments, tool call ID
Step = list[Call] | str


@dataclass
class Script:
    """An agent-loop FunctionModel script. The step is chosen by how many responses the history
    already holds, so a script carries on across a resume. Records what the model was shown."""

    steps: list[Step]
    calls: int = 0
    shown: list[Any] = field(default_factory=list)

    def __call__(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.calls += 1
        last = messages[-1]
        if isinstance(last, ModelRequest):
            self.shown.extend(last.parts)
        n = sum(isinstance(m, ModelResponse) for m in messages)
        step = self.steps[n] if n < len(self.steps) else "Done."
        if isinstance(step, str):
            return ModelResponse(parts=[TextPart(step)])
        return ModelResponse(
            parts=[ToolCallPart(runtime_name(t), a, tool_call_id=c) for t, a, c in step]
        )

    def result(self, call_id: str) -> Any:
        """The tool result the model received for ``call_id`` (the latest, if several)."""
        found = [
            p.content
            for p in self.shown
            if isinstance(p, (ToolReturnPart, RetryPromptPart)) and p.tool_call_id == call_id
        ]
        assert found, f"the model was shown no result for {call_id}"
        return found[-1]


@dataclass
class Judge:
    """A fixed-workflow judgement model: returns ``output`` as the typed result. Records the
    prompts it saw and the tools it was offered."""

    output: dict[str, Any]
    calls: int = 0
    prompts: list[str] = field(default_factory=list)
    tools_offered: list[str] = field(default_factory=list)

    def __call__(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        self.calls += 1
        self.tools_offered.extend(t.name for t in info.function_tools)
        for m in messages:
            if isinstance(m, ModelRequest):
                self.prompts.extend(str(getattr(p, "content", "")) for p in m.parts)
        [output_tool] = info.output_tools
        return ModelResponse(parts=[ToolCallPart(output_tool.name, self.output)])


# --- The governed stack ----------------------------------------------------------------------


@dataclass
class Harness:
    registry: ToolRegistry
    config: Configuration
    world_data: dict[str, Any] = field(default_factory=lambda: copy.deepcopy(WORLD))
    now: datetime = MONDAY_10
    store: InMemoryAuthorisationStore = field(default_factory=InMemoryAuthorisationStore)
    audit: InMemoryAuditSink = field(default_factory=InMemoryAuditSink)
    events: InMemoryEventStore = field(default_factory=InMemoryEventStore)
    state: InMemoryThreadStateStore = field(default_factory=InMemoryThreadStateStore)
    wf_state: InMemoryWorkflowStateStore = field(default_factory=InMemoryWorkflowStateStore)
    events_made: int = 0

    def __post_init__(self) -> None:
        self.world = World.from_scenario(copy.deepcopy(self.world_data))
        self.facts = FakeFactsProvider(self.world)
        self.connectors: dict[str, FakeConnector] = fake_connectors(self.world, lambda: self.now)
        common: dict[str, Any] = {
            "registry": self.registry,
            "config_source": self.config_for,
            "store": self.store,
            "audit": self.audit,
            "clock": lambda: self.now,
        }
        self.gate = SMEGate(**common, facts=self.facts)
        self.executor = GovernedToolExecutor(
            **common, facts=self.facts, connectors=self.connectors, ledger=InMemoryActionLedger()
        )
        self.approvals = ApprovalService(**common, events=self.events)

    def config_for(self, agent_id: str) -> Configuration | None:
        return self.config if agent_id == "credit_control" else None

    def set_config(self, **agent_fields: Any) -> None:
        self.config = replace(self.config, agent=self.config.agent.model_copy(update=agent_fields))

    # Runners

    def runner(self, script: Script, *, agent: Agent[RunDeps, Any] | None = None) -> PydanticRunner:
        built = agent or build_agent(self.config, self.registry, FunctionModel(script))
        return PydanticRunner(
            agents={"credit_control": built},
            registry=self.registry,
            gate=self.gate,
            executor=self.executor,
            config_source=self.config_for,
            events=self.events,
            state=self.state,
            clock=lambda: self.now,
            price=PRICE,
        )

    def workflow_runner(
        self, workflow: Workflow, judge: Judge, *, price: ModelPrice = PRICE
    ) -> FixedWorkflowRunner:
        return FixedWorkflowRunner(
            workflows={"credit_control": WorkflowAgent(workflow, FunctionModel(judge))},
            registry=self.registry,
            gate=self.gate,
            executor=self.executor,
            config_source=self.config_for,
            events=self.events,
            state=self.wf_state,
            clock=lambda: self.now,
            price=price,
        )

    # Events

    async def start_event(
        self,
        *,
        prompt: str = "Chase INV-2041.",
        thread: str = "thread-1",
        mail: InboundEmail | None = None,
    ) -> str:
        self.events_made += 1
        return await self.events.put(
            StartEvent(
                event_id=f"evt-{self.events_made}",
                thread_id=thread,
                client_id="demo-client",
                agent_id="credit_control",
                actor_id="credit_control",
                prompt=prompt,
                email=mail,
            )
        )

    async def start(
        self, runner: PydanticRunner, prompt: str = "Chase INV-2041.", thread: str = "thread-1"
    ) -> ThreadCheckpoint:
        await runner.start(await self.start_event(prompt=prompt, thread=thread))
        return await self.checkpoint(thread)

    async def start_workflow(
        self,
        runner: FixedWorkflowRunner,
        mail: InboundEmail | None = None,
        thread: str = "thread-1",
    ) -> WorkflowCheckpoint:
        await runner.start(await self.start_event(thread=thread, mail=mail or email()))
        return await self.wf_checkpoint(thread)

    async def decide(
        self,
        decision: Decision,
        *,
        thread: str = "thread-1",
        reviewer: str = OWNER,
        action_id: str | None = None,
    ) -> str:
        if action_id is None:
            cp = await self.state.get(thread)
            wf = await self.wf_state.get(thread)
            if cp is not None and cp.pending:
                [pending] = cp.pending
                action_id = pending.action_id
            elif wf is not None and wf.pending is not None:
                action_id = wf.pending.action_id
            else:
                raise AssertionError(f"nothing pending on {thread}")
        return await self.approvals.decide(
            thread_id=thread, action_id=action_id, reviewer=reviewer, decision=decision
        )

    async def resume(
        self, runner: PydanticRunner, event_id: str, thread: str = "thread-1"
    ) -> ThreadCheckpoint:
        await runner.resume(event_id)
        return await self.checkpoint(thread)

    async def resume_workflow(
        self, runner: FixedWorkflowRunner, event_id: str, thread: str = "thread-1"
    ) -> WorkflowCheckpoint:
        await runner.resume(event_id)
        return await self.wf_checkpoint(thread)

    # State

    async def checkpoint(self, thread: str = "thread-1") -> ThreadCheckpoint:
        cp = await self.state.get(thread)
        assert cp is not None
        return cp

    async def wf_checkpoint(self, thread: str = "thread-1") -> WorkflowCheckpoint:
        cp = await self.wf_state.get(thread)
        assert cp is not None
        return cp

    def decisions_for(self, tool: str) -> list[dict[str, Any]]:
        return [e.payload for e in self.audit.of_kind("decision") if e.payload.get("tool") == tool]

    def kinds_for(self, action_id: str) -> list[str]:
        return [e.kind for e in self.audit.entries if e.action_id == action_id]
