"""Core contracts and configuration. Imports Pydantic only, never pydantic_ai or DBOS (Impl. Ch. 4)."""

from sme_agent_framework.core.configuration import (
    AgentConfig,
    ClientConfig,
    Configuration,
    ConfigurationError,
    PolicyFile,
    check_consistency,
    load_configuration,
)
from sme_agent_framework.core.models import (
    HIGH_RISK,
    GateDecision,
    ProposedAction,
    Risk,
    ToolResult,
    Verdict,
    is_canonical_tool_name,
)

__all__ = [
    "HIGH_RISK",
    "AgentConfig",
    "ClientConfig",
    "Configuration",
    "ConfigurationError",
    "GateDecision",
    "PolicyFile",
    "ProposedAction",
    "Risk",
    "ToolResult",
    "Verdict",
    "check_consistency",
    "is_canonical_tool_name",
    "load_configuration",
]
