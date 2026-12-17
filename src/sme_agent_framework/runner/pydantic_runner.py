"""PydanticRunner: the agent-loop path (Impl. Ch. 10, 12, 13; Design v3.1 Section 2.4; T7).

A run segment is one ``agent.run``. It ends when the LLM gives its final answer, when a call needs
approval, or when a running limit is reached. Every segment ends with a checkpoint:

* ``start(event_id)`` takes a ``StartEvent`` and runs a new segment on its thread;
* ``resume(approval_event_id)`` takes the owner's ``ApprovalEvent`` and runs the next segment,
  answering the pending call with approve (``ToolApproved``), edit (``ToolApproved`` with the
  reviewed arguments) or decline (``ToolDenied``).

Nothing waits for a person inside a run: the run ends on ask, with the pending calls and their
action IDs saved, and a later event starts a new segment (Impl. Ch. 12, 13.1). A checkpoint
restores state, not authority: on resume the gate judges the call again under the current
configuration, and only an unused, unexpired approval of exactly that digest turns its ask into
an allow.

Running limits (``max_llm_calls``, ``max_tool_calls``, ``max_llm_spend_eur``) count across every
segment of the thread, because the cumulative usage is saved and carried into the next segment.

D17: this runner works with in-memory state and no DBOS workflow (E15). T9 runs the same runner
inside a DBOS workflow: its own I/O goes through ``durable`` steps (``runner.durable``) and the
agent's model requests through Pydantic AI's ``DBOSDurability`` capability.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from pydantic import TypeAdapter
from pydantic_ai import Agent, DeferredToolRequests, DeferredToolResults, ToolApproved, ToolDenied
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import UsageLimitExceeded
from pydantic_ai.messages import ModelMessage, ModelMessagesTypeAdapter
from pydantic_ai.models import Model
from pydantic_ai.usage import RunUsage, UsageLimits

from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.core.configuration import Configuration
from sme_agent_framework.core.interfaces import Clock, ConfigSource, Gate, ToolExecutor
from sme_agent_framework.core.models import RunContextData
from sme_agent_framework.persistence.state import (
    PendingCall,
    ThreadCheckpoint,
    ThreadStateStore,
)
from sme_agent_framework.runner.deps import ModelPrice, RunDeps
from sme_agent_framework.runner.durable import (
    INLINE,
    STEP_CONFIG,
    STEP_EVENT,
    STEP_LOAD,
    STEP_SAVE,
    Durable,
)
from sme_agent_framework.runner.events import (
    Approve,
    Decline,
    Edit,
    EventStore,
)
from sme_agent_framework.runner.governance import RunLimitsCapability, SMEGovernanceCapability
from sme_agent_framework.runner.tools import agent_tools

AgentOutput = str | DeferredToolRequests
SMEAgent = Agent[RunDeps, AgentOutput]

_usage_adapter: TypeAdapter[RunUsage] = TypeAdapter(RunUsage)

NOT_REVIEWED = (
    "Not reviewed yet. Propose this again once the owner has decided on the other action."
)


class RunnerError(RuntimeError):
    """The event cannot be run: wrong thread state, unknown agent, or a mismatch."""


def build_agent(
    config: Configuration,
    registry: ToolRegistry,
    model: Model | str,
    *,
    governed: bool = True,
    durability: Sequence[AbstractCapability[RunDeps]] = (),
) -> SMEAgent:
    """Build the agent once per configuration (Impl. Ch. 10).

    Only the agent's allowed tools are registered. ``governed=False`` leaves out the governance
    capability; it exists only to prove that the tools then fail closed (E9). ``durability`` adds
    the durable-execution capability (``DBOSDurability``, T9); it must be built before DBOS starts.
    """
    capabilities: list[Any] = [RunLimitsCapability()]
    if governed:
        capabilities.append(SMEGovernanceCapability())
    capabilities.extend(durability)
    agent: SMEAgent = Agent(
        model,
        name=config.agent.agent,
        deps_type=RunDeps,
        output_type=[str, DeferredToolRequests],
        instructions=config.instructions_text,
        tools=agent_tools(registry, config.agent.tools),
        capabilities=capabilities,
    )
    return agent


def dump_messages(messages: Sequence[ModelMessage]) -> bytes:
    return ModelMessagesTypeAdapter.dump_json(list(messages))


def load_messages(data: bytes) -> list[ModelMessage]:
    return ModelMessagesTypeAdapter.validate_json(data)


def load_usage(data: bytes) -> RunUsage:
    return _usage_adapter.validate_json(data) if data and data != b"{}" else RunUsage()


class PydanticRunner:
    def __init__(
        self,
        *,
        agents: Mapping[str, SMEAgent],
        registry: ToolRegistry,
        gate: Gate,
        executor: ToolExecutor,
        config_source: ConfigSource,
        events: EventStore,
        state: ThreadStateStore,
        clock: Clock,
        price: ModelPrice,
        durable: Durable = INLINE,
    ):
        self._agents = dict(agents)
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
        """Run a new segment for a start event. Returns the segment's run ID."""
        taker = self._durable.run_id  # the same run, if recovered, gets the event back
        event = await self._durable.step(
            STEP_EVENT, lambda: self._events.take_start(event_id, run_id=taker)
        )
        existing = await self._load(event.thread_id)
        if existing is not None:
            if existing.status == "awaiting_approval":
                # Phase 2 parks such events or replans (Impl. Ch. 11).
                raise RunnerError(f"thread {event.thread_id} is awaiting approval")
            if (existing.client_id, existing.agent_id) != (event.client_id, event.agent_id):
                raise RunnerError(f"thread {event.thread_id} belongs to another client or agent")

        run_id = event.event_id
        checkpoint = ThreadCheckpoint(
            thread_id=event.thread_id,
            client_id=event.client_id,
            agent_id=event.agent_id,
            actor_id=event.actor_id,
            status="running",
            segments=(existing.segments if existing else 0) + 1,
            run_id=run_id,
            policy_version="",
            messages_json=existing.messages_json if existing else b"[]",
            usage_json=existing.usage_json if existing else b"{}",
            history=(*existing.history, existing.run_id) if existing else (),
        )
        revision = existing.revision if existing else 0

        config = await self._config(event.agent_id, event.client_id)
        if isinstance(config, str):
            await self._save(replace(checkpoint, status="stopped", error=config), revision)
            return run_id
        checkpoint = replace(checkpoint, policy_version=config.policy.policy_version)
        deps = self._deps(checkpoint, config)
        await self._run(
            checkpoint,
            revision,
            deps,
            prompt=event.prompt,
            history=load_messages(checkpoint.messages_json) if existing else None,
        )
        return run_id

    # Resume --------------------------------------------------------------------------------

    async def resume(self, approval_event_id: str) -> str:
        """Run the next segment with the owner's decision. Returns the segment's run ID."""
        taker = self._durable.run_id
        event = await self._durable.step(
            STEP_EVENT, lambda: self._events.take_approval(approval_event_id, run_id=taker)
        )
        existing = await self._load(event.thread_id)
        if existing is None or existing.status != "awaiting_approval":
            raise RunnerError(f"thread {event.thread_id} is not awaiting approval")
        if event.action_id not in {pc.action_id for pc in existing.pending}:
            raise RunnerError(f"{event.action_id} is not pending on thread {event.thread_id}")

        run_id = event.event_id
        checkpoint = replace(
            existing,
            status="running",
            segments=existing.segments + 1,
            run_id=run_id,
            history=(*existing.history, existing.run_id),
            output=None,
            error=None,
        )
        config = await self._config(existing.agent_id, existing.client_id)
        if isinstance(config, str):
            # E10: a disabled agent dispatches nothing, even for a matter awaiting approval.
            await self._save(replace(checkpoint, status="stopped", error=config), existing.revision)
            return run_id
        checkpoint = replace(checkpoint, policy_version=config.policy.policy_version)

        approvals: dict[str, ToolApproved | ToolDenied] = {}
        for pc in existing.pending:
            if pc.action_id != event.action_id:
                approvals[pc.call_id] = ToolDenied(NOT_REVIEWED)
                continue
            match event.decision:
                case Approve():
                    approvals[pc.call_id] = ToolApproved()
                case Edit(args=args):
                    approvals[pc.call_id] = ToolApproved(override_args=dict(args))
                case Decline(message=message):
                    approvals[pc.call_id] = ToolDenied(message)

        deps = self._deps(checkpoint, config)
        deps.resumed_action_ids = {pc.call_id: pc.action_id for pc in existing.pending}
        await self._run(
            replace(checkpoint, pending=()),
            existing.revision,
            deps,
            history=load_messages(existing.messages_json),
            deferred=DeferredToolResults(approvals=dict(approvals)),
        )
        return run_id

    # Running a segment ---------------------------------------------------------------------

    async def _run(
        self,
        checkpoint: ThreadCheckpoint,
        revision: int,
        deps: RunDeps,
        *,
        prompt: str | None = None,
        history: list[ModelMessage] | None = None,
        deferred: DeferredToolResults | None = None,
    ) -> ThreadCheckpoint:
        agent = self._agents.get(checkpoint.agent_id)
        if agent is None:
            raise RunnerError(f"no agent built for {checkpoint.agent_id}")
        usage = load_usage(checkpoint.usage_json)
        limits = deps.limits
        try:
            result = await agent.run(
                prompt,
                deps=deps,
                message_history=history,
                deferred_tool_results=deferred,
                usage=copy.deepcopy(usage),  # the run updates it in place
                # A backstop only: RunLimitsCapability normally ends the run gracefully first.
                usage_limits=UsageLimits(
                    request_limit=limits.max_llm_calls + 1,
                    tool_calls_limit=limits.max_tool_calls,
                ),
            )
        except UsageLimitExceeded as exc:
            final = replace(checkpoint, status="limit_reached", error=str(exc))
        except Exception as exc:  # noqa: BLE001 - recorded on the thread; nothing is retried
            final = replace(checkpoint, status="failed", error=f"{type(exc).__name__}: {exc}")
        else:
            final = self._after(
                checkpoint, deps, result.output, result.all_messages(), result.usage
            )
        return await self._save(final, revision)

    def _after(
        self,
        checkpoint: ThreadCheckpoint,
        deps: RunDeps,
        output: AgentOutput,
        messages: list[ModelMessage],
        usage: RunUsage,
    ) -> ThreadCheckpoint:
        done = replace(
            checkpoint,
            messages_json=dump_messages(messages),
            usage_json=_usage_adapter.dump_json(usage),
            spend_eur=self._price.estimate(usage.input_tokens, usage.output_tokens),
        )
        if isinstance(output, DeferredToolRequests):
            if output.calls:
                return replace(done, status="failed", error="unexpected external tool calls")
            pending = tuple(self._pending(output, call_id) for call_id in _ids(output))
            return replace(done, status="awaiting_approval", pending=pending)
        if deps.stopped is not None:
            return replace(done, status="limit_reached", output=output, error=deps.stopped)
        return replace(done, status="completed", output=output)

    @staticmethod
    def _pending(output: DeferredToolRequests, call_id: str) -> PendingCall:
        meta = output.metadata.get(call_id, {})
        return PendingCall(
            call_id=call_id,
            action_id=str(meta["action_id"]),
            tool=str(meta["tool"]),
            args=dict(meta["args"]),
            digest=str(meta["digest"]),
            reason=str(meta["reason"]),
            rule_ids=tuple(str(r) for r in meta["rule_ids"]),
        )

    def _deps(self, checkpoint: ThreadCheckpoint, config: Configuration) -> RunDeps:
        return RunDeps(
            context=RunContextData(
                client_id=checkpoint.client_id,
                agent_id=checkpoint.agent_id,
                thread_id=checkpoint.thread_id,
                run_id=checkpoint.run_id,
                actor_id=checkpoint.actor_id,
                policy_version=config.policy.policy_version,
            ),
            registry=self._registry,
            gate=self._gate,
            executor=self._executor,
            limits=config.agent.limits,
            price=self._price,
            durable=self._durable,
        )

    async def _load(self, thread_id: str) -> ThreadCheckpoint | None:
        return await self._durable.step(STEP_LOAD, lambda: self._state.get(thread_id))

    async def _config(self, agent_id: str, client_id: str) -> Configuration | str:
        """Read once per segment and recorded, so a recovered segment takes the same path. The
        executor still checks the live configuration before every dispatch (E10)."""

        async def read() -> Configuration | str:
            return self._runnable_config(agent_id, client_id)

        return await self._durable.step(STEP_CONFIG, read)

    def _runnable_config(self, agent_id: str, client_id: str) -> Configuration | str:
        """The current configuration, or the reason the agent may not run."""
        config = self._config_source(agent_id)
        if config is None or config.client.client != client_id:
            return f"agent {agent_id!r} is not configured for {client_id}"
        if not config.agent.enabled:
            return f"agent {agent_id!r} is disabled"
        if config.agent.style != "agent_loop":
            return f"agent {agent_id!r} is configured for the {config.agent.style} style"
        return config

    async def _save(self, checkpoint: ThreadCheckpoint, revision: int) -> ThreadCheckpoint:
        """Recorded; if this run is recovered after the save but before it was recorded, the
        store recognises the run's own save and returns it (DBOS GO condition 3)."""
        run_id = self._durable.run_id

        async def save() -> ThreadCheckpoint:
            return await self._state.save(
                replace(checkpoint, updated_at=self._clock()),
                expected_revision=revision,
                run_id=run_id,
            )

        return await self._durable.step(STEP_SAVE, save)


def _ids(output: DeferredToolRequests) -> list[str]:
    return [call.tool_call_id for call in output.approvals]
