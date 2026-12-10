"""Pydantic AI capabilities for the agent-loop path (Impl. Ch. 9, 9.1, 10; T7).

``SMEGovernanceCapability`` is an adapter, not the rule engine. Its ``before_tool_execute`` hook
receives the validated arguments, builds the proposal from trusted run context, asks the gate and
translates the verdict:

* allow: the permit ID is handed to the tool wrapper through ``deps.permits``; arguments are
  returned unchanged (no rewriting after authorisation).
* deny:  ``SkipToolExecution`` with the reason; the LLM receives it as the tool result.
* ask:   ``ApprovalRequired``; the gate has already saved the pending proposal. The run ends with
  ``DeferredToolRequests``.

On resume the hook runs again for the approved call (checked against pydantic-ai 2.79.0). The
framework's "approved" flag is ignored: the gate decides, using the trusted approval store. An
approval that has expired, was already used, or was for other arguments makes the gate ask again,
and the call is deferred again.

``RunLimitsCapability`` applies the agent's running limits (D7, D12) before each model request:
LLM calls, tool calls and estimated spend, counted across every segment of the matter. When a
limit is reached it ends the run with a final message instead of raising, so the conversation and
the outcome of every tool call already made are kept in the checkpoint.
"""

from __future__ import annotations

from pydantic import BaseModel
from pydantic_ai import ApprovalRequired, RunContext
from pydantic_ai.capabilities import AbstractCapability, ValidatedToolArgs
from pydantic_ai.exceptions import SkipModelRequest, SkipToolExecution
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models import ModelRequestContext
from pydantic_ai.tools import ToolDefinition

from sme_agent_framework.connectors.catalogue import UnknownTool
from sme_agent_framework.core.models import ToolResult
from sme_agent_framework.runner.deps import RunDeps
from sme_agent_framework.runner.durable import STEP_GATE

ARGS_PARAM = "args"  # every framework tool takes its arguments model as one parameter


def denied(reason: str, **data: object) -> dict[str, object]:
    """The tool result the LLM sees for a refused call."""
    return ToolResult(status="denied", data={"reason": reason, **data}).model_dump(mode="json")


class SMEGovernanceCapability(AbstractCapability[RunDeps]):
    async def before_tool_execute(
        self,
        ctx: RunContext[RunDeps],
        *,
        call: ToolCallPart,
        tool_def: ToolDefinition,
        args: ValidatedToolArgs,
    ) -> ValidatedToolArgs:
        d = ctx.deps
        try:
            spec = d.registry.by_runtime_name(tool_def.name)
        except UnknownTool:
            raise SkipToolExecution(denied(f"{tool_def.name} is not a registered tool")) from None
        model = args.get(ARGS_PARAM)
        if not isinstance(model, spec.args_model) or set(args) != {ARGS_PARAM}:
            raise SkipToolExecution(denied("unexpected tool arguments"))

        p = d.registry.proposal(
            d.context,
            call.tool_call_id,
            spec.name,
            model,
            turn=ctx.run_step,
            action_id=d.action_id(call.tool_call_id),
        )
        decision = await d.durable.step(STEP_GATE, lambda: d.gate.evaluate(p))
        d.decisions.append((p.action_id, decision))

        if decision.verdict == "deny":
            raise SkipToolExecution(denied(decision.reason, rule_ids=decision.rule_ids))
        if decision.verdict == "ask":
            raise ApprovalRequired(
                {
                    "action_id": p.action_id,
                    "digest": p.action_digest(),
                    "tool": p.tool,
                    "args": p.args,
                    "reason": decision.reason,
                    "rule_ids": decision.rule_ids,
                }
            )
        if decision.verdict != "allow" or not decision.permit_id:
            raise RuntimeError("the gate returned no valid authorisation")
        d.permits[p.action_id] = decision.permit_id
        return args


class RunLimitsCapability(AbstractCapability[RunDeps]):
    async def before_model_request(
        self, ctx: RunContext[RunDeps], request_context: ModelRequestContext
    ) -> ModelRequestContext:
        d = ctx.deps
        reason = d.stopped or self._limit_reached(ctx)
        if reason is not None:
            d.stopped = reason
            raise SkipModelRequest(
                ModelResponse(
                    parts=[TextPart(f"Run stopped: {reason}. The matter is with the owner.")]
                )
            )
        return request_context

    @staticmethod
    def _limit_reached(ctx: RunContext[RunDeps]) -> str | None:
        limits, usage = ctx.deps.limits, ctx.usage
        if usage.requests >= limits.max_llm_calls:
            return f"the limit of {limits.max_llm_calls} LLM calls was reached"
        if usage.tool_calls >= limits.max_tool_calls:
            return f"the limit of {limits.max_tool_calls} tool calls was reached"
        spend = ctx.deps.price.estimate(usage.input_tokens, usage.output_tokens)
        if spend >= limits.max_llm_spend_eur:
            return f"the estimated LLM spend reached EUR {limits.max_llm_spend_eur}"
        return None


def tool_args(model: BaseModel) -> ValidatedToolArgs:
    """The validated-args mapping Pydantic AI passes for a framework tool."""
    return {ARGS_PARAM: model}
