"""Agent tool wrappers (Impl. Ch. 10; T7).

One Pydantic AI tool per allowed catalogue entry, registered under its runtime name
(``gmail__send_reminder``) with its arguments model as the single parameter, so the LLM sees the
model's fields and nothing else.

The wrapper never calls a connector. It rebuilds the proposal from the arguments it actually
received, takes the permit the governance hook left for that action, and asks the executor. With
no permit, as when the governance capability is missing (E9), the executor refuses and the error
ends the run: the tool fails closed.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel
from pydantic_ai import RunContext, Tool

from sme_agent_framework.connectors.catalogue import ToolRegistry, ToolSpec
from sme_agent_framework.runner.deps import RunDeps
from sme_agent_framework.runner.durable import STEP_EXECUTE


def _tool(spec: ToolSpec) -> Tool[RunDeps]:
    async def call(ctx: RunContext[RunDeps], args: BaseModel) -> dict[str, Any]:
        d = ctx.deps
        call_id = ctx.tool_call_id
        if call_id is None:
            raise RuntimeError("tool called without a tool call ID")
        action_id = d.action_id(call_id)
        permit_id = d.permits.pop(action_id, "")
        p = d.registry.proposal(
            d.context, call_id, spec.name, args, turn=ctx.run_step, action_id=action_id
        )
        result = await d.durable.step(STEP_EXECUTE, lambda: d.executor.execute(p, permit_id))
        return result.model_dump(mode="json")

    # Real annotation objects, so Pydantic AI builds the schema from this tool's arguments model.
    call.__annotations__ = {
        "ctx": RunContext[RunDeps],
        "args": spec.args_model,
        "return": dict[str, Any],
    }
    call.__name__ = spec.runtime_name
    return Tool(
        call,
        name=spec.runtime_name,
        description=spec.description,
        sequential=spec.risk != "read",  # change-making calls run one at a time
    )


def agent_tools(registry: ToolRegistry, allowed: Iterable[str]) -> list[Tool[RunDeps]]:
    """Tools for the canonical names an agent is allowed, in catalogue order."""
    allowed_set = set(allowed)
    unknown = sorted(allowed_set - {spec.name for spec in registry})
    if unknown:
        raise ValueError(f"not in the catalogue: {', '.join(unknown)}")
    return [_tool(spec) for spec in registry if spec.name in allowed_set]
