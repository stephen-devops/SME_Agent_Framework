"""Shared typed data contracts: ProposedAction, GateDecision, ToolResult (Impl. Ch. 4.1).

Imports Pydantic only, never pydantic_ai or DBOS (Impl. Ch. 4), so the gate and executor stay
independent of the agent runtime.

Arguments are JSON values only. Money and other decimals travel as strings (Pydantic dumps a
Decimal as a string in JSON mode), never as floats. A frozen model does not freeze the ``args``
dict, so ``action_digest()`` is recomputed on every call and the executor compares it with the
digest bound into the permit (Impl. Ch. 4.1, 8).
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

Risk = Literal["read", "write_internal", "external_message", "money", "delete"]
"""Tool risk class, declared by the developer in the catalogue; never taken from the model."""

HIGH_RISK: frozenset[str] = frozenset({"external_message", "money", "delete"})
"""Risk classes denied by default when no rule covers them (D8)."""

Verdict = Literal["allow", "deny", "ask"]

TOOL_NAME_PATTERN = r"^[a-z][a-z0-9]*(?:_[a-z0-9]+)*\.[a-z][a-z0-9]*(?:_[a-z0-9]+)*$"
"""Canonical ``connector.action`` name (Reconciliation note Section 4).

Lower case, with single underscores inside each part. Double underscores are excluded so that the
runtime name (dot replaced by ``__``) maps back unambiguously.
"""

ToolName = Annotated[str, StringConstraints(pattern=TOOL_NAME_PATTERN)]
NonEmptyStr = Annotated[str, StringConstraints(min_length=1)]
Email = Annotated[str, StringConstraints(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", max_length=254)]

_TOOL_NAME_RE = re.compile(TOOL_NAME_PATTERN)


def is_canonical_tool_name(name: str) -> bool:
    return _TOOL_NAME_RE.fullmatch(name) is not None


def check_json_value(value: Any, path: str = "args") -> None:
    """Raise ValueError unless ``value`` is built only from JSON types, with no floats."""
    if value is None or isinstance(value, (bool, str, int)):
        return
    if isinstance(value, float):
        raise ValueError(  # noqa: TRY004 - Pydantic only converts ValueError to ValidationError
            f"{path}: floats are not allowed; send money and decimals as strings"
        )
    if isinstance(value, list):
        for i, item in enumerate(value):
            check_json_value(item, f"{path}[{i}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError(  # noqa: TRY004 - see above
                    f"{path}: object keys must be strings, got {type(key).__name__}"
                )
            check_json_value(item, f"{path}.{key}")
        return
    raise ValueError(f"{path}: {type(value).__name__} is not a JSON value")


def canonical_json(value: Any) -> bytes:
    """Deterministic encoding used for digests: sorted keys, no whitespace, UTF-8."""
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


_EXECUTION_COORDINATES = {"run_id", "turn"}


class ProposedAction(BaseModel):
    """One proposed tool call, built by trusted code from validated arguments.

    ``risk``, ``client_id``, ``actor_id`` and ``policy_version`` come from the registry and trusted
    runtime context, never from the model.

    Two fields are not in Impl. Ch. 4.1:

    * ``agent_id``: the allowlist is per agent (Design v3.1 Section 2.6) and a client may run
      several agents.
    * ``turn``: the trip round the agent loop (or the fixed-workflow step) the proposal belongs to.
      The gate needs it for the one-change-per-turn rule (D9).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    client_id: NonEmptyStr
    agent_id: NonEmptyStr
    thread_id: NonEmptyStr
    run_id: NonEmptyStr
    turn: Annotated[int, Field(ge=0)]
    action_id: NonEmptyStr
    tool: ToolName
    args: dict[str, Any]
    risk: Risk
    actor_id: NonEmptyStr
    policy_version: NonEmptyStr

    @field_validator("args")
    @classmethod
    def _args_are_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        check_json_value(value)
        return value

    def action_digest(self) -> str:
        """SHA-256 over the action itself, including the current contents of ``args``.

        Binds client, agent, thread, action ID, tool, arguments, risk, actor and policy version.
        Leaves out ``run_id`` and ``turn``: they say when the action was proposed, not what it
        is, and a call that was asked and then approved is resumed in a new run segment and turn
        under its original action ID (Impl. Ch. 9, 12).
        """
        body = self.model_dump(mode="json", exclude=_EXECUTION_COORDINATES)
        return hashlib.sha256(canonical_json(body)).hexdigest()


class GateDecision(BaseModel):
    """The gate's verdict on one proposal. Only an allow can carry a permit."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    verdict: Verdict
    reason: NonEmptyStr
    rule_ids: list[str] = Field(default_factory=list)
    permit_id: str | None = None

    @model_validator(mode="after")
    def _permit_only_on_allow(self) -> GateDecision:
        if self.permit_id is not None and self.verdict != "allow":
            raise ValueError(f"a {self.verdict!r} decision cannot carry a permit")
        return self


class ToolResult(BaseModel):
    """Outcome of one dispatch. ``unknown`` means the effect may or may not have happened."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    status: Literal["ok", "denied", "failed", "unknown"]
    data: dict[str, Any] = Field(default_factory=dict)
    external_ref: str | None = None
    evidence_refs: list[str] = Field(default_factory=list)

    @field_validator("data")
    @classmethod
    def _data_is_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        check_json_value(value, "data")
        return value


class RunContextData(BaseModel):
    """Trusted context for one run segment, used to build proposals (Impl. Ch. 5, 9).

    Comes from verified intake and configuration, never from the model.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    client_id: NonEmptyStr
    agent_id: NonEmptyStr
    thread_id: NonEmptyStr
    run_id: NonEmptyStr
    actor_id: NonEmptyStr
    policy_version: NonEmptyStr


class AuditEntry(BaseModel):
    """One audit record, written by the gate, executor or approval service through AuditSink only
    (D11; Impl. Ch. 15). The sink adds sequence numbers and hashes (T6).

    Every entry records the policy version it was decided under (Reconciliation note Section 3).
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: Literal["decision", "dispatch", "outcome", "approval"]
    client_id: NonEmptyStr
    agent_id: NonEmptyStr
    thread_id: NonEmptyStr
    run_id: NonEmptyStr
    action_id: NonEmptyStr
    policy_version: NonEmptyStr
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime

    @field_validator("payload")
    @classmethod
    def _payload_is_json(cls, value: dict[str, Any]) -> dict[str, Any]:
        check_json_value(value, "payload")
        return value


class InvoiceFacts(BaseModel):
    """Trusted facts about one invoice, from the read-only FactsProvider (D10)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    invoice_id: NonEmptyStr
    contact_email: str
    status: Literal["DRAFT", "SUBMITTED", "AUTHORISED", "PAID", "VOIDED"]
    amount: Decimal
    balance: Decimal
    total_paid: Decimal

    @property
    def paid(self) -> bool:
        """Paid in full, by status or by recorded payments."""
        return self.status == "PAID" or self.total_paid >= self.amount
