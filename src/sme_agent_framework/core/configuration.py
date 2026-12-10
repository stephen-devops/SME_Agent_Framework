"""Configuration models for the three files and start-up validation (Reconciliation note Section 3).

Layout under one configuration root::

    agents/<agent>.yaml      agent file   - developer may change
    policy/<policy>.yaml     policy file  - owner approves each version
    client.yaml              client file  - shared by all of a client's agents
    prompts/...              instructions referenced by the agent file

Every model rejects unknown fields. ``load_configuration`` refuses to start (raises
ConfigurationError listing every problem found) if:

* a tool is not in the catalogue,
* a rule type is unknown,
* a threshold is inconsistent (ask above deny),
* an agent has a money, delete or external_message tool with no rule that covers it.

It also rejects broken references between the files (policy version, roles, instructions file).
The catalogue is passed in as a mapping of canonical tool name to risk class, so this module does
not depend on the registry (T3).

Money values are Decimal (Reconciliation note, notes for the developer). A YAML float such as
``0.50`` is converted through its decimal string form, so it is exact.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PositiveInt,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from sme_agent_framework.core.models import HIGH_RISK, Email, NonEmptyStr, Risk, ToolName

Identifier = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]*$")]
"""Lower-case identifier used for agent IDs and role names."""


def _reject_bool(value: Any) -> Any:
    if isinstance(value, bool):
        raise ValueError(  # noqa: TRY004 - Pydantic only converts ValueError to ValidationError
            "expected an amount, not true/false"
        )
    return value


Money = Annotated[Decimal, BeforeValidator(_reject_bool), Field(ge=0)]
"""Non-negative EUR amount, held as Decimal."""


class ConfigurationError(Exception):
    """Configuration is invalid; the service must not start."""

    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__("invalid configuration:\n  - " + "\n  - ".join(problems))


class _ConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# ---------------------------------------------------------------------------------------------
# Agent file
# ---------------------------------------------------------------------------------------------


class ModelSpec(_ConfigModel):
    provider: Literal["anthropic", "openai"]
    name: NonEmptyStr
    fallback: NonEmptyStr | None = None


class EventTrigger(_ConfigModel):
    source: NonEmptyStr
    filter: NonEmptyStr | None = None


class ScheduleTrigger(_ConfigModel):
    schedule: NonEmptyStr


class RunLimits(_ConfigModel):
    """Running limits, checked by the runner and never compared with business amounts (D7)."""

    max_llm_calls: PositiveInt
    max_tool_calls: PositiveInt
    max_llm_spend_eur: Annotated[Money, Field(gt=0)]


class AgentConfig(_ConfigModel):
    agent: Identifier
    version: NonEmptyStr
    owner: Identifier  # a role, resolved in the client file
    enabled: bool
    purpose: NonEmptyStr
    style: Literal["agent_loop", "fixed_workflow"]
    model: ModelSpec
    instructions: NonEmptyStr  # path relative to the configuration root
    tools: Annotated[list[ToolName], Field(min_length=1)]
    triggers: list[EventTrigger | ScheduleTrigger] = Field(default_factory=list)
    limits: RunLimits
    policy: NonEmptyStr  # the policy_version of the policy file this agent runs under

    @field_validator("tools")
    @classmethod
    def _no_duplicate_tools(cls, tools: list[str]) -> list[str]:
        duplicates = sorted({t for t in tools if tools.count(t) > 1})
        if duplicates:
            raise ValueError(f"tools listed more than once: {', '.join(duplicates)}")
        return tools

    @field_validator("instructions")
    @classmethod
    def _instructions_stay_inside_root(cls, value: str) -> str:
        path = Path(value)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("must be a relative path inside the configuration root")
        return value


# ---------------------------------------------------------------------------------------------
# Policy file
# ---------------------------------------------------------------------------------------------

AppliesTo = Annotated[list[Risk | ToolName], Field(min_length=1)]
"""Risk classes and/or canonical tool names a rule applies to (Design v3.1 Section 2.6)."""


class _Rule(_ConfigModel):
    applies_to: AppliesTo


class ExternalMessageRule(_Rule):
    type: Literal["external_message"]
    ask_if: Literal["first_contact"]


class TransactionValueRule(_Rule):
    type: Literal["transaction_value"]
    ask_over_eur: Money | None = None
    deny_over_eur: Money | None = None

    @model_validator(mode="after")
    def _thresholds_consistent(self) -> TransactionValueRule:
        if self.ask_over_eur is None and self.deny_over_eur is None:
            raise ValueError("set ask_over_eur, deny_over_eur or both")
        if (
            self.ask_over_eur is not None
            and self.deny_over_eur is not None
            and self.ask_over_eur > self.deny_over_eur
        ):
            raise ValueError(
                f"ask_over_eur ({self.ask_over_eur}) is above deny_over_eur ({self.deny_over_eur})"
            )
        return self


class WorkingHoursRule(_Rule):
    type: Literal["working_hours"]
    outside: Literal["ask", "deny"]


class RateLimitRule(_Rule):
    type: Literal["rate_limit"]
    max_per_thread: PositiveInt
    over: Literal["ask", "deny"]


Rule = Annotated[
    ExternalMessageRule | TransactionValueRule | WorkingHoursRule | RateLimitRule,
    Field(discriminator="type"),
]


class PolicyFile(_ConfigModel):
    policy_version: NonEmptyStr
    approved_by: Identifier  # a role, resolved in the client file
    approved_on: date
    rules: list[Rule] = Field(default_factory=list)


# ---------------------------------------------------------------------------------------------
# Client file
# ---------------------------------------------------------------------------------------------

_DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


def _parse_working_hours(value: Any) -> Any:
    """Parse ``'mon-fri 08:00-18:00'`` (days may also be a comma list, e.g. ``mon,wed-fri``)."""
    if not isinstance(value, str):
        return value
    match = re.fullmatch(r"\s*(\S+)\s+(\d{2}:\d{2})-(\d{2}:\d{2})\s*", value)
    if match is None:
        raise ValueError("expected '<days> HH:MM-HH:MM', for example 'mon-fri 08:00-18:00'")
    days: set[int] = set()
    for part in match[1].split(","):
        first, _, last = part.partition("-")
        last = last or first
        if first not in _DAYS or last not in _DAYS:
            raise ValueError(f"unknown day in {part!r}; use {', '.join(_DAYS)}")
        start, end = _DAYS.index(first), _DAYS.index(last)
        if end < start:
            raise ValueError(f"day range {part!r} runs backwards")
        days.update(range(start, end + 1))
    return {"days": days, "start": match[2], "end": match[3]}


class WorkingHours(_ConfigModel):
    days: frozenset[Annotated[int, Field(ge=0, le=6)]]  # 0 = Monday
    start: time
    end: time

    @model_validator(mode="after")
    def _start_before_end(self) -> WorkingHours:
        if self.start >= self.end:
            raise ValueError("start must be before end (overnight hours are not supported)")
        return self


def _parse_duration(value: Any) -> Any:
    """Parse ``'30m'``, ``'4h'`` or ``'2d'``."""
    if not isinstance(value, str):
        return value
    match = re.fullmatch(r"\s*(\d+)\s*([mhd])\s*", value)
    if match is None:
        raise ValueError("expected a duration such as '30m', '4h' or '2d'")
    unit = {"m": "minutes", "h": "hours", "d": "days"}[match[2]]
    return timedelta(**{unit: int(match[1])})


class RoleSpec(_ConfigModel):
    approver: Email
    deputy: Email | None = None


class UnattendedSettings(_ConfigModel):
    """Unattended operation (Design v3.1 Section 2.7.1). Only the documented values are accepted."""

    wait_per_approver: Annotated[timedelta, BeforeValidator(_parse_duration)]
    resting_state: Literal["drafts_only"]
    on_no_answer: Literal["hand_to_person"]
    limit_extension: Literal["none"]

    @field_validator("wait_per_approver")
    @classmethod
    def _positive_wait(cls, value: timedelta) -> timedelta:
        if value <= timedelta(0):
            raise ValueError("must be longer than zero")
        return value


class ClientConfig(_ConfigModel):
    client: Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_-]*$")]
    roles: Annotated[dict[Identifier, RoleSpec], Field(min_length=1)]
    working_hours: Annotated[WorkingHours, BeforeValidator(_parse_working_hours)]
    timezone: NonEmptyStr
    unattended: UnattendedSettings

    @field_validator("timezone")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError(f"unknown time zone {value!r}") from None
        return value

    @property
    def tz(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)


# ---------------------------------------------------------------------------------------------
# Cross-file validation and loading
# ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Configuration:
    """The validated agent, policy and client files for one agent."""

    agent: AgentConfig
    policy: PolicyFile
    client: ClientConfig
    instructions_text: str


def check_consistency(
    agent: AgentConfig,
    policy: PolicyFile,
    client: ClientConfig,
    catalogue: Mapping[str, Risk],
) -> list[str]:
    """Return every problem found across the three files; an empty list means valid."""
    problems: list[str] = []

    if agent.policy != policy.policy_version:
        problems.append(
            f"agent {agent.agent!r} runs under policy {agent.policy!r}, "
            f"but the policy file is {policy.policy_version!r}"
        )
    if agent.owner not in client.roles:
        problems.append(f"agent owner role {agent.owner!r} is not defined in the client file")
    if policy.approved_by not in client.roles:
        problems.append(
            f"policy approver role {policy.approved_by!r} is not defined in the client file"
        )

    for tool in agent.tools:
        if tool not in catalogue:
            problems.append(f"agent tool {tool!r} is not in the tool catalogue")

    for index, rule in enumerate(policy.rules):
        for target in rule.applies_to:
            if "." in target and target not in catalogue:
                problems.append(
                    f"policy rule {index} ({rule.type}) applies to {target!r}, "
                    "which is not in the tool catalogue"
                )

    for tool in agent.tools:
        risk = catalogue.get(tool)
        if risk is None or risk not in HIGH_RISK:
            continue
        covered = any(risk in rule.applies_to or tool in rule.applies_to for rule in policy.rules)
        if not covered:
            problems.append(f"agent tool {tool!r} has risk {risk!r} but no policy rule covers it")

    return problems


def _read_yaml(path: Path) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise ConfigurationError([f"{path}: file not found"]) from None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigurationError([f"{path}: not valid YAML: {exc}"]) from None
    if not isinstance(data, dict):
        raise ConfigurationError([f"{path}: expected a mapping at the top level"])
    return data


def _parse[M: BaseModel](model: type[M], path: Path) -> M:
    data = _read_yaml(path)
    try:
        return model.model_validate(data)
    except ValidationError as exc:
        problems = []
        for error in exc.errors():
            location = ".".join(str(part) for part in error["loc"]) or "(top level)"
            problems.append(f"{path}: {location}: {error['msg']}")
        raise ConfigurationError(problems) from None


def load_configuration(root: Path, agent_name: str, catalogue: Mapping[str, Risk]) -> Configuration:
    """Load and validate ``agents/<agent_name>.yaml`` with its policy and client files.

    Raises ConfigurationError, listing every problem, if anything is wrong.
    """
    root = Path(root)
    agent = _parse(AgentConfig, root / "agents" / f"{agent_name}.yaml")
    if agent.agent != agent_name:
        raise ConfigurationError(
            [f"agents/{agent_name}.yaml declares agent {agent.agent!r}; the names must match"]
        )
    policy = _parse(PolicyFile, root / "policy" / f"{agent.policy}.yaml")
    client = _parse(ClientConfig, root / "client.yaml")

    problems = check_consistency(agent, policy, client, catalogue)

    instructions_path = root / agent.instructions
    instructions_text = ""
    if instructions_path.is_file():
        instructions_text = instructions_path.read_text(encoding="utf-8")
    else:
        problems.append(f"instructions file {agent.instructions!r} not found under {root}")

    if problems:
        raise ConfigurationError(problems)
    return Configuration(
        agent=agent, policy=policy, client=client, instructions_text=instructions_text
    )
