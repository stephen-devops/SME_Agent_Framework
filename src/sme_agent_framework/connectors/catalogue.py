"""Tool registry: canonical and runtime names, argument schemas, risk classes (Impl. Ch. 6;
Reconciliation note Section 4; Design v3.1 Section 2.5).

Naming. Every tool has one canonical name ``connector.action``. It is the only name used in
configuration, policy files, scenarios, the Agent Card, audit entries and the activity view. LLM
providers reject dots in tool names, so the registry derives a runtime name by replacing the dot
with a double underscore (``xero__find_invoice``) and maps it back before anything is recorded.
Canonical names never contain a double underscore, so the mapping is reversible. Nothing outside
the registry and the runner should see a runtime name.

The registry holds metadata only. It has no connector handles: connectors are given to the
executor alone (T5), so the gate and runner can read the catalogue without being able to act.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from decimal import Decimal
from types import MappingProxyType
from typing import Any, Literal

from pydantic import BaseModel, ValidationError

from sme_agent_framework.core.models import (
    ProposedAction,
    Risk,
    RunContextData,
    is_canonical_tool_name,
)

Idempotency = Literal["not_needed", "vendor_key", "reconcile"]
"""How a repeated call is kept from acting twice (Design v3.1 Section 2.5).

* ``not_needed``: the tool only reads, so repeating it is harmless.
* ``vendor_key``: the vendor deduplicates on the idempotency key (the action ID).
* ``reconcile``: the vendor has no key; after an uncertain outcome the executor searches the
  vendor for the effect (for example a marker header on sent mail) and never blindly retries.
"""

RUNTIME_SEPARATOR = "__"
_RUNTIME_NAME_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")  # accepted by Anthropic and OpenAI


class UnknownTool(LookupError):
    """No tool with that canonical or runtime name is registered."""


class InvalidArguments(ValueError):
    """Arguments do not match the tool's schema."""

    def __init__(self, tool: str, error: ValidationError):
        self.tool = tool
        self.errors = error.errors(include_url=False)
        details = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or '(arguments)'}: {e['msg']}"
            for e in self.errors
        )
        super().__init__(f"invalid arguments for {tool}: {details}")


def runtime_name(canonical: str) -> str:
    return canonical.replace(".", RUNTIME_SEPARATOR, 1)


def canonical_name(runtime: str) -> str:
    connector, sep, action = runtime.partition(RUNTIME_SEPARATOR)
    return f"{connector}.{action}" if sep else runtime


def action_id_for(context: RunContextData, call_id: str) -> str:
    """Stable action ID for one tool call in one run segment (Impl. Ch. 9).

    Includes the run ID because provider tool-call IDs are only unique within a conversation,
    and pydantic-ai's TestModel reuses them across turns. The runner (T7) keeps the action ID of
    a deferred call with its pending proposal, so a resumed segment reuses the original ID.
    """
    if not call_id:
        raise ValueError("call_id must not be empty")
    return f"{context.run_id}:{call_id}"


@dataclass(frozen=True)
class ToolSpec:
    """One narrow action (Design v3.1 Section 2.5; the Tool interface of Section 2.13).

    The risk class is declared here by the developer and cannot be changed by configuration.
    ``recipient_arg`` names the argument holding the external recipient (required for
    external_message tools); ``amount_arg`` names the Decimal amount (required for money tools).
    The gate reads these instead of guessing argument names.
    """

    name: str
    description: str
    risk: Risk
    args_model: type[BaseModel]
    idempotency: Idempotency
    undo: str | None = None
    recipient_arg: str | None = None
    amount_arg: str | None = None
    connector: str = field(init=False)
    action: str = field(init=False)

    def __post_init__(self) -> None:
        if not is_canonical_tool_name(self.name):
            raise ValueError(f"{self.name!r} is not a canonical connector.action name")
        connector, action = self.name.split(".")
        object.__setattr__(self, "connector", connector)
        object.__setattr__(self, "action", action)

        if not self.description.strip():
            raise ValueError(f"{self.name}: description is required")
        if self.args_model.model_config.get("extra") != "forbid":
            raise ValueError(f"{self.name}: args_model must reject unknown fields")
        if self.risk == "read" and self.idempotency != "not_needed":
            raise ValueError(f"{self.name}: read tools use idempotency 'not_needed'")
        if self.risk != "read" and self.idempotency == "not_needed":
            raise ValueError(
                f"{self.name}: a {self.risk} tool must declare how repeats are prevented"
            )
        if self.undo is not None and not is_canonical_tool_name(self.undo):
            raise ValueError(f"{self.name}: undo {self.undo!r} is not a canonical tool name")

        fields = self.args_model.model_fields
        if self.risk == "external_message":
            if self.recipient_arg is None or self.recipient_arg not in fields:
                raise ValueError(
                    f"{self.name}: external_message tools must name their recipient_arg"
                )
        elif self.recipient_arg is not None:
            raise ValueError(f"{self.name}: recipient_arg is only for external_message tools")
        if self.risk == "money":
            if self.amount_arg is None or self.amount_arg not in fields:
                raise ValueError(f"{self.name}: money tools must name their amount_arg")
            if fields[self.amount_arg].annotation is not Decimal:
                raise ValueError(f"{self.name}: {self.amount_arg} must be a Decimal")
        elif self.amount_arg is not None:
            raise ValueError(f"{self.name}: amount_arg is only for money tools")

        if not _RUNTIME_NAME_RE.fullmatch(runtime_name(self.name)):
            raise ValueError(f"{self.name}: runtime name is too long for LLM providers")

    @property
    def runtime_name(self) -> str:
        return runtime_name(self.name)


class ToolRegistry:
    """The catalogue of registered tools for one deployment."""

    def __init__(self, specs: Iterable[ToolSpec]):
        by_name: dict[str, ToolSpec] = {}
        for spec in specs:
            if spec.name in by_name:
                raise ValueError(f"tool {spec.name!r} registered twice")
            by_name[spec.name] = spec
        for spec in by_name.values():
            if spec.undo is not None and spec.undo not in by_name:
                raise ValueError(f"{spec.name}: undo tool {spec.undo!r} is not registered")
        self._specs: Mapping[str, ToolSpec] = MappingProxyType(by_name)
        self._catalogue: Mapping[str, Risk] = MappingProxyType(
            {name: spec.risk for name, spec in by_name.items()}
        )
        self._by_runtime: Mapping[str, ToolSpec] = MappingProxyType(
            {spec.runtime_name: spec for spec in by_name.values()}
        )

    def __contains__(self, name: object) -> bool:
        return name in self._specs

    def __iter__(self) -> Iterator[ToolSpec]:
        return iter(self._specs.values())

    def __len__(self) -> int:
        return len(self._specs)

    def get(self, name: str) -> ToolSpec:
        """Look up a tool by canonical name."""
        try:
            return self._specs[name]
        except KeyError:
            raise UnknownTool(f"no tool named {name!r}") from None

    def by_runtime_name(self, runtime: str) -> ToolSpec:
        """Look up a tool by the provider-safe name the LLM used."""
        try:
            return self._by_runtime[runtime]
        except KeyError:
            raise UnknownTool(f"no tool with runtime name {runtime!r}") from None

    def catalogue(self) -> Mapping[str, Risk]:
        """Canonical name to risk class, for configuration validation and the Agent Card."""
        return self._catalogue

    def validate_args(self, tool: str, raw_args: Mapping[str, Any] | BaseModel) -> BaseModel:
        """Validate arguments against the tool's schema and return the typed model."""
        spec = self.get(tool)
        data = raw_args.model_dump() if isinstance(raw_args, BaseModel) else raw_args
        try:
            return spec.args_model.model_validate(data)
        except ValidationError as exc:
            raise InvalidArguments(tool, exc) from None

    def canonical_args(self, tool: str, raw_args: Mapping[str, Any] | BaseModel) -> dict[str, Any]:
        """Validated arguments as canonical JSON values (money and dates become strings)."""
        return self.validate_args(tool, raw_args).model_dump(mode="json")

    def proposal(
        self,
        context: RunContextData,
        call_id: str,
        tool: str,
        raw_args: Mapping[str, Any] | BaseModel,
        *,
        turn: int,
        action_id: str | None = None,
    ) -> ProposedAction:
        """Build a proposal from trusted context and validated arguments (Impl. Ch. 9, 10).

        ``tool`` is the canonical name. The risk class comes from the registry, identity and
        policy version from ``context``; nothing comes from the model except the arguments,
        which are validated first. ``turn`` is the agent-loop turn or workflow step (D9).
        ``action_id`` overrides the derived ID, for a resumed call.
        """
        spec = self.get(tool)
        return ProposedAction(
            client_id=context.client_id,
            agent_id=context.agent_id,
            thread_id=context.thread_id,
            run_id=context.run_id,
            turn=turn,
            action_id=action_id or action_id_for(context, call_id),
            tool=spec.name,
            args=self.canonical_args(tool, raw_args),
            risk=spec.risk,
            actor_id=context.actor_id,
            policy_version=context.policy_version,
        )


def phase1_registry() -> ToolRegistry:
    """The five Phase 1 tools (Reconciliation note Section 4; D15)."""
    from sme_agent_framework.connectors import bank, gmail, xero

    return ToolRegistry([*xero.TOOLS, *gmail.TOOLS, *bank.TOOLS])
