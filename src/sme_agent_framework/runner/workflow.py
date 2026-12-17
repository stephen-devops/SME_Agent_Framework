"""FixedWorkflowRunner: the fixed-workflow path (Design v3.1 Section 2.4.1; D14; T8).

The developer writes the steps as ordinary code. The LLM is called once per run, at the judgement
point, and returns a typed result. The code, not the LLM, decides what happens next. Every action
goes through the same gate and executor as the agent loop, called directly, with no capability
hook. The executor checks the permit against the actual arguments in both styles.

A workflow is a ``Workflow``:

* ``judgement_type``, ``instructions`` and ``judgement_prompt(email)``: the one LLM call;
* ``next_action(email, judgement, steps)``: a pure function of the saved state that returns the
  next ``Action`` to propose, or ``Finish``. Being pure, it can be called again after a resume and
  carries on from where the workflow stopped.

Each action is its own turn, so one change per turn (D9) holds by construction. On ask, the run
ends with the pending step saved; ``resume(approval_event_id)`` applies the owner's decision
(approve or edit: the gate judges the action again; decline: recorded and the workflow goes on),
then continues the workflow. Running limits apply as in the agent loop (D7, D12).

Under DBOS (T9) the runner's I/O goes through ``durable`` steps, including each gate decision and
executor call, and the judgement's model request through ``DBOSDurability``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Protocol

from pydantic import BaseModel
from pydantic_ai import Agent
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.models import Model

from sme_agent_framework.connectors.catalogue import InvalidArguments, ToolRegistry, UnknownTool
from sme_agent_framework.core.configuration import Configuration
from sme_agent_framework.core.interfaces import Clock, ConfigSource, Gate, ToolExecutor
from sme_agent_framework.core.models import RunContextData, ToolResult
from sme_agent_framework.execution.executor import ExecutionRefused
from sme_agent_framework.persistence.state import (
    PendingStep,
    StepRecord,
    WorkflowCheckpoint,
    WorkflowStateStore,
)
from sme_agent_framework.runner.deps import ModelPrice
from sme_agent_framework.runner.durable import (
    INLINE,
    STEP_CONFIG,
    STEP_EVENT,
    STEP_EXECUTE,
    STEP_GATE,
    STEP_LOAD,
    STEP_SAVE,
    Durable,
)
from sme_agent_framework.runner.events import (
    Approve,
    Decline,
    Edit,
    EventStore,
    InboundEmail,
)
from sme_agent_framework.runner.pydantic_runner import RunnerError


@dataclass(frozen=True)
class Action:
    """The next action to propose. ``step`` names it and is its tool call ID."""

    step: str
    tool: str  # canonical name
    args: dict[str, Any]


@dataclass(frozen=True)
class Finish:
    summary: str


class Workflow(Protocol):
    # Read-only, so an implementation may declare a narrower judgement type.
    @property
    def name(self) -> str: ...

    @property
    def judgement_type(self) -> type[BaseModel]: ...

    @property
    def instructions(self) -> str: ...

    def judgement_prompt(self, email: InboundEmail) -> str: ...

    def next_action(
        self, email: InboundEmail, judgement: BaseModel, steps: Sequence[StepRecord]
    ) -> Action | Finish: ...


@dataclass(frozen=True)
class WorkflowAgent:
    """A workflow and the model it uses for its judgement."""

    workflow: Workflow
    model: Model | str
    durability: Sequence[AbstractCapability[None]] = ()  # DBOSDurability under DBOS (T9)

    def judge_agent(self) -> Agent[None, BaseModel]:
        # No tools and no governance hook: the LLM can only return the typed judgement.
        agent: Agent[None, BaseModel] = Agent(
            self.model,
            name=self.workflow.name,
            output_type=self.workflow.judgement_type,
            instructions=self.workflow.instructions,
            capabilities=list(self.durability),
        )
        return agent


class FixedWorkflowRunner:
    def __init__(
        self,
        *,
        workflows: Mapping[str, WorkflowAgent],
        registry: ToolRegistry,
        gate: Gate,
        executor: ToolExecutor,
        config_source: ConfigSource,
        events: EventStore,
        state: WorkflowStateStore,
        clock: Clock,
        price: ModelPrice,
        durable: Durable = INLINE,
    ):
        self._workflows = dict(workflows)
        self._agents = {agent_id: w.judge_agent() for agent_id, w in self._workflows.items()}
        self._registry = registry
        self._gate = gate
        self._executor = executor
        self._config_source = config_source
        self._events = events
        self._state = state
        self._clock = clock
        self._price = price
        self._durable = durable

    # Start ---------------------------------------------------------------------------------

    async def start(self, event_id: str) -> str:
        taker = self._durable.run_id  # the same run, if recovered, gets the event back
        event = await self._durable.step(
            STEP_EVENT, lambda: self._events.take_start(event_id, run_id=taker)
        )
        if event.email is None:
            raise RunnerError(f"event {event_id} carries no email for a fixed workflow")
        wf = self._workflows.get(event.agent_id)
        if wf is None:
            raise RunnerError(f"no fixed workflow for agent {event.agent_id}")
        existing = await self._load(event.thread_id)
        if existing is not None and existing.status == "awaiting_approval":
            raise RunnerError(f"thread {event.thread_id} is awaiting approval")

        checkpoint = WorkflowCheckpoint(
            thread_id=event.thread_id,
            client_id=event.client_id,
            agent_id=event.agent_id,
            actor_id=event.actor_id,
            workflow=wf.workflow.name,
            status="running",
            segments=(existing.segments if existing else 0) + 1,
            run_id=event.event_id,
            policy_version="",
            trigger=event.email.model_dump(mode="json"),
            history=(*existing.history, existing.run_id) if existing else (),
        )
        revision = existing.revision if existing else 0
        config = await self._config(event.agent_id, event.client_id)
        if isinstance(config, str):
            await self._save(replace(checkpoint, status="stopped", error=config), revision)
            return event.event_id
        checkpoint = replace(checkpoint, policy_version=config.policy.policy_version)

        # The one LLM call: a typed judgement on the email.
        limits = config.agent.limits
        try:
            result = await self._agents[event.agent_id].run(
                wf.workflow.judgement_prompt(event.email)
            )
        except Exception as exc:  # noqa: BLE001 - recorded on the thread
            await self._save(
                replace(checkpoint, status="failed", error=f"{type(exc).__name__}: {exc}"),
                revision,
            )
            return event.event_id
        usage = result.usage
        checkpoint = replace(
            checkpoint,
            judgement=result.output.model_dump(mode="json"),
            llm_calls=usage.requests,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            spend_eur=self._price.estimate(usage.input_tokens, usage.output_tokens),
        )
        if checkpoint.spend_eur >= limits.max_llm_spend_eur:
            checkpoint = replace(
                checkpoint,
                status="limit_reached",
                error=f"the estimated LLM spend reached EUR {limits.max_llm_spend_eur}",
            )
            await self._save(checkpoint, revision)
            return event.event_id
        await self._continue(checkpoint, revision, config, wf.workflow)
        return event.event_id

    # Resume --------------------------------------------------------------------------------

    async def resume(self, approval_event_id: str) -> str:
        taker = self._durable.run_id
        event = await self._durable.step(
            STEP_EVENT, lambda: self._events.take_approval(approval_event_id, run_id=taker)
        )
        existing = await self._load(event.thread_id)
        if existing is None or existing.status != "awaiting_approval" or existing.pending is None:
            raise RunnerError(f"thread {event.thread_id} is not awaiting approval")
        pending = existing.pending
        if pending.action_id != event.action_id:
            raise RunnerError(f"{event.action_id} is not pending on thread {event.thread_id}")
        wf = self._workflows[existing.agent_id]

        checkpoint = replace(
            existing,
            status="running",
            segments=existing.segments + 1,
            run_id=event.event_id,
            history=(*existing.history, existing.run_id),
            error=None,
        )
        config = await self._config(existing.agent_id, existing.client_id)
        if isinstance(config, str):
            # E10: nothing is dispatched for a disabled agent, even after approval.
            await self._save(replace(checkpoint, status="stopped", error=config), existing.revision)
            return event.event_id
        checkpoint = replace(checkpoint, policy_version=config.policy.policy_version, pending=None)

        match event.decision:
            case Decline(message=message):
                record = StepRecord(
                    step=pending.step,
                    action_id=pending.action_id,
                    tool=pending.tool,
                    args=pending.args,
                    verdict="declined",
                    result=ToolResult(
                        status="denied", data={"code": "declined", "reason": message}
                    ).model_dump(mode="json"),
                )
                checkpoint = replace(checkpoint, steps=(*checkpoint.steps, record))
            case Approve() | Edit():
                args = event.decision.args if isinstance(event.decision, Edit) else pending.args
                action = Action(step=pending.step, tool=pending.tool, args=args)
                checkpoint = await self._act(
                    checkpoint, action, config, action_id=pending.action_id
                )
                if checkpoint.status == "awaiting_approval":
                    await self._save(checkpoint, existing.revision)
                    return event.event_id
        await self._continue(checkpoint, existing.revision, config, wf.workflow)
        return event.event_id

    # The workflow loop ---------------------------------------------------------------------

    async def _continue(
        self,
        checkpoint: WorkflowCheckpoint,
        revision: int,
        config: Configuration,
        workflow: Workflow,
    ) -> WorkflowCheckpoint:
        email = InboundEmail.model_validate(checkpoint.trigger)
        judgement = workflow.judgement_type.model_validate(checkpoint.judgement)
        limits = config.agent.limits
        while checkpoint.status == "running":
            try:
                nxt = workflow.next_action(email, judgement, checkpoint.steps)
            except Exception as exc:  # noqa: BLE001 - a workflow bug ends the run
                checkpoint = replace(
                    checkpoint, status="failed", error=f"{type(exc).__name__}: {exc}"
                )
                break
            if isinstance(nxt, Finish):
                checkpoint = replace(checkpoint, status="completed", output=nxt.summary)
                break
            if checkpoint.tool_calls >= limits.max_tool_calls:
                checkpoint = replace(
                    checkpoint,
                    status="limit_reached",
                    error=f"the limit of {limits.max_tool_calls} tool calls was reached",
                )
                break
            checkpoint = await self._act(checkpoint, nxt, config)
        return await self._save(checkpoint, revision)

    async def _act(
        self,
        checkpoint: WorkflowCheckpoint,
        action: Action,
        config: Configuration,
        *,
        action_id: str | None = None,
    ) -> WorkflowCheckpoint:
        """Propose one action to the gate and, if allowed, run it through the executor."""
        context = RunContextData(
            client_id=checkpoint.client_id,
            agent_id=checkpoint.agent_id,
            thread_id=checkpoint.thread_id,
            run_id=checkpoint.run_id,
            actor_id=checkpoint.actor_id,
            policy_version=config.policy.policy_version,
        )
        turn = checkpoint.turn + 1
        checkpoint = replace(checkpoint, turn=turn)
        try:
            p = self._registry.proposal(
                context, action.step, action.tool, action.args, turn=turn, action_id=action_id
            )
        except (UnknownTool, InvalidArguments) as exc:
            # The workflow's own code built a bad action: a bug, not something to retry.
            return replace(checkpoint, status="failed", error=f"{type(exc).__name__}: {exc}")

        decision = await self._durable.step(STEP_GATE, lambda: self._gate.evaluate(p))
        if decision.verdict == "ask":
            return replace(
                checkpoint,
                status="awaiting_approval",
                pending=PendingStep(
                    step=action.step,
                    action_id=p.action_id,
                    tool=p.tool,
                    args=p.args,
                    digest=p.action_digest(),
                    reason=decision.reason,
                    rule_ids=tuple(decision.rule_ids),
                ),
            )
        if decision.verdict == "allow" and decision.permit_id:
            try:
                permit_id = decision.permit_id
                result = await self._durable.step(
                    STEP_EXECUTE, lambda: self._executor.execute(p, permit_id)
                )
            except ExecutionRefused as exc:  # a control failure: stop, as the agent loop does
                return replace(checkpoint, status="failed", error=f"ExecutionRefused: {exc}")
            checkpoint = replace(checkpoint, tool_calls=checkpoint.tool_calls + 1)
        else:
            result = ToolResult(
                status="denied", data={"reason": decision.reason, "rule_ids": decision.rule_ids}
            )
        record = StepRecord(
            step=action.step,
            action_id=p.action_id,
            tool=p.tool,
            args=p.args,
            verdict=decision.verdict,
            result=result.model_dump(mode="json"),
        )
        return replace(checkpoint, steps=(*checkpoint.steps, record))

    def _runnable_config(self, agent_id: str, client_id: str) -> Configuration | str:
        config = self._config_source(agent_id)
        if config is None or config.client.client != client_id:
            return f"agent {agent_id!r} is not configured for {client_id}"
        if not config.agent.enabled:
            return f"agent {agent_id!r} is disabled"
        if config.agent.style != "fixed_workflow":
            return f"agent {agent_id!r} is configured for the {config.agent.style} style"
        return config

    async def _load(self, thread_id: str) -> WorkflowCheckpoint | None:
        return await self._durable.step(STEP_LOAD, lambda: self._state.get(thread_id))

    async def _config(self, agent_id: str, client_id: str) -> Configuration | str:
        async def read() -> Configuration | str:
            return self._runnable_config(agent_id, client_id)

        return await self._durable.step(STEP_CONFIG, read)

    async def _save(self, checkpoint: WorkflowCheckpoint, revision: int) -> WorkflowCheckpoint:
        """Recorded; if this run is recovered after the save but before it was recorded, the
        store recognises the run's own save and returns it (DBOS GO condition 3)."""
        run_id = self._durable.run_id

        async def save() -> WorkflowCheckpoint:
            return await self._state.save(
                replace(checkpoint, updated_at=self._clock()),
                expected_revision=revision,
                run_id=run_id,
            )

        return await self._durable.step(STEP_SAVE, save)
