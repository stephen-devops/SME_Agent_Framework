"""Contracts from Impl. Ch. 4.1: ProposedAction, GateDecision, ToolResult."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from sme_agent_framework.core.models import (
    GateDecision,
    ProposedAction,
    ToolResult,
    is_canonical_tool_name,
)


def proposal(**overrides: Any) -> ProposedAction:
    fields: dict[str, Any] = {
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "thread_id": "thread-1",
        "run_id": "run-1",
        "turn": 0,
        "action_id": "action-1",
        "tool": "gmail.send_reminder",
        "args": {"invoice_id": "INV-2041", "recipient": "accounts@buyer.ie", "message": "Hello"},
        "risk": "external_message",
        "actor_id": "credit_control",
        "policy_version": "credit-v1",
    }
    fields.update(overrides)
    return ProposedAction(**fields)


class TestProposedAction:
    def test_valid_proposal(self) -> None:
        p = proposal()
        assert p.tool == "gmail.send_reminder"
        assert p.risk == "external_message"

    def test_is_frozen(self) -> None:
        p = proposal()
        with pytest.raises(ValidationError):
            p.tool = "bank.pay"

    def test_unknown_field_rejected(self) -> None:
        with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
            proposal(reasoning="the LLM says it is fine")

    def test_unknown_risk_rejected(self) -> None:
        with pytest.raises(ValidationError):
            proposal(risk="harmless")

    @pytest.mark.parametrize("field", ["client_id", "agent_id", "action_id", "actor_id"])
    def test_empty_ids_rejected(self, field: str) -> None:
        with pytest.raises(ValidationError):
            proposal(**{field: ""})

    @pytest.mark.parametrize(
        "tool", ["xero_find_invoice", "xero__find_invoice", "Xero.find", "x.y.z"]
    )
    def test_non_canonical_tool_name_rejected(self, tool: str) -> None:
        with pytest.raises(ValidationError):
            proposal(tool=tool)

    def test_float_argument_rejected(self) -> None:
        with pytest.raises(ValidationError, match="floats are not allowed"):
            proposal(tool="bank.pay", risk="money", args={"amount": 6200.0})

    def test_nested_float_argument_rejected(self) -> None:
        with pytest.raises(ValidationError, match=r"args\.lines\[0\]\.amount"):
            proposal(args={"lines": [{"amount": 1.5}]})

    def test_non_json_argument_rejected(self) -> None:
        with pytest.raises(ValidationError, match="Decimal is not a JSON value"):
            proposal(args={"amount": Decimal("6200.00")})

    def test_money_as_string_accepted(self) -> None:
        p = proposal(tool="bank.pay", risk="money", args={"amount": "6200.00", "payee": "X"})
        assert p.args["amount"] == "6200.00"


class TestActionDigest:
    def test_stable_and_independent_of_key_order(self) -> None:
        a = proposal(args={"invoice_id": "INV-2041", "recipient": "r@x.ie"})
        b = proposal(args={"recipient": "r@x.ie", "invoice_id": "INV-2041"})
        assert a.action_digest() == b.action_digest()
        assert len(a.action_digest()) == 64

    @pytest.mark.parametrize(
        "change",
        [
            {
                "args": {
                    "invoice_id": "INV-2041",
                    "recipient": "attacker@evil.example",
                    "message": "Hello",
                }
            },
            {"client_id": "other-client"},
            {"action_id": "action-2"},
            {"tool": "gmail.reply"},
            {"policy_version": "credit-v2"},
            {"actor_id": "someone_else"},
        ],
    )
    def test_any_change_changes_digest(self, change: dict[str, Any]) -> None:
        assert proposal().action_digest() != proposal(**change).action_digest()

    def test_execution_coordinates_not_in_digest(self) -> None:
        # A resumed run re-proposes the same action under a new run ID and turn; an approval of
        # the original digest must still match it.
        assert proposal().action_digest() == proposal(run_id="run-2", turn=7).action_digest()

    def test_negative_turn_rejected(self) -> None:
        with pytest.raises(ValidationError):
            proposal(turn=-1)

    def test_mutating_args_after_construction_changes_digest(self) -> None:
        # A frozen model does not freeze its dict (Impl. Ch. 4.1); the digest must notice.
        p = proposal()
        before = p.action_digest()
        p.args["recipient"] = "attacker@evil.example"
        assert p.action_digest() != before


class TestGateDecision:
    def test_allow_with_permit(self) -> None:
        d = GateDecision(verdict="allow", reason="read", rule_ids=["default"], permit_id="p-1")
        assert d.permit_id == "p-1"

    @pytest.mark.parametrize("verdict", ["deny", "ask"])
    def test_only_allow_carries_permit(self, verdict: str) -> None:
        with pytest.raises(ValidationError, match="cannot carry a permit"):
            GateDecision(verdict=verdict, reason="x", permit_id="p-1")  # type: ignore[arg-type]

    def test_unknown_verdict_rejected(self) -> None:
        with pytest.raises(ValidationError):
            GateDecision(verdict="maybe", reason="x")  # type: ignore[arg-type]

    def test_reason_required(self) -> None:
        with pytest.raises(ValidationError):
            GateDecision(verdict="deny", reason="")


class TestToolResult:
    def test_defaults(self) -> None:
        r = ToolResult(status="ok")
        assert r.data == {} and r.evidence_refs == [] and r.external_ref is None

    def test_defaults_not_shared(self) -> None:
        a, b = ToolResult(status="ok"), ToolResult(status="ok")
        assert a.data is not b.data

    def test_unknown_status_rejected(self) -> None:
        with pytest.raises(ValidationError):
            ToolResult(status="maybe_sent")  # type: ignore[arg-type]

    def test_float_data_rejected(self) -> None:
        with pytest.raises(ValidationError, match="floats are not allowed"):
            ToolResult(status="ok", data={"balance": 1840.0})


@pytest.mark.parametrize(
    ("name", "ok"),
    [
        ("xero.find_invoice", True),
        ("gmail.send_reminder", True),
        ("bank.pay", True),
        ("xero__find_invoice", False),
        ("xero.find__invoice", False),
        ("xero.find_invoice_", False),
        ("xero", False),
        ("XERO.find", False),
    ],
)
def test_canonical_tool_names(name: str, ok: bool) -> None:
    assert is_canonical_tool_name(name) is ok


def test_contracts_do_not_import_runtime_libraries() -> None:
    # Impl. Ch. 4: core imports Pydantic but not pydantic_ai or DBOS.
    import subprocess
    import sys

    code = (
        "import sys, sme_agent_framework.core; "
        "bad = [m for m in sys.modules if m.split('.')[0] in ('pydantic_ai', 'dbos')]; "
        "print(bad); sys.exit(1 if bad else 0)"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], check=False, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stdout + result.stderr
