"""Tool registry: canonical and runtime names, schemas, proposals (Reconciliation note Section 4)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict

from sme_agent_framework.connectors.catalogue import (
    InvalidArguments,
    ToolRegistry,
    ToolSpec,
    UnknownTool,
    action_id_for,
    canonical_name,
    runtime_name,
)
from sme_agent_framework.core.configuration import load_configuration
from sme_agent_framework.core.models import RunContextData

CONTEXT = RunContextData(
    client_id="demo-client",
    agent_id="credit_control",
    thread_id="thread-1",
    run_id="run-1",
    actor_id="credit_control",
    policy_version="credit-v1",
)

PAY = {
    "payee": "Supplier Ltd",
    "iban": "IE29AIBK93115212345678",
    "amount": "6200",
    "currency": "EUR",
}
REMINDER = {
    "invoice_id": "INV-2041",
    "to": "accounts@buyer.ie",
    "subject": "Invoice INV-2041",
    "body": "A friendly reminder.",
}


class Args(BaseModel):
    model_config = ConfigDict(extra="forbid")
    to: str = "x@y.ie"
    amount: Decimal = Decimal(1)


def spec(**overrides: Any) -> ToolSpec:
    fields: dict[str, Any] = {
        "name": "demo.act",
        "description": "Demo.",
        "risk": "write_internal",
        "args_model": Args,
        "idempotency": "vendor_key",
    }
    fields.update(overrides)
    return ToolSpec(**fields)


class TestPhase1Catalogue:
    def test_tools_and_risk_classes_match_section_4(self, registry: ToolRegistry) -> None:
        assert dict(registry.catalogue()) == {
            "xero.find_invoice": "read",
            "xero.list_payments": "read",
            "gmail.reply": "external_message",
            "gmail.send_reminder": "external_message",
            "bank.pay": "money",
        }

    def test_catalogue_is_read_only(self, registry: ToolRegistry) -> None:
        with pytest.raises(TypeError):
            registry.catalogue()["bank.pay"] = "read"  # type: ignore[index]

    def test_example_configuration_validates_against_registry(self, registry: ToolRegistry) -> None:
        import sme_agent_framework.applications.credit_control as cc

        load_configuration(
            Path(cc.__file__).parent / "config", "credit_control", registry.catalogue()
        )

    def test_specs_expose_connector_and_action(self, registry: ToolRegistry) -> None:
        s = registry.get("gmail.send_reminder")
        assert (s.connector, s.action) == ("gmail", "send_reminder")
        assert s.recipient_arg == "to"
        assert registry.get("bank.pay").amount_arg == "amount"

    def test_every_tool_has_schema_for_llm(self, registry: ToolRegistry) -> None:
        for s in registry:
            schema = s.args_model.model_json_schema()
            assert schema["additionalProperties"] is False
            assert s.description


class TestNaming:
    @pytest.mark.parametrize(
        ("canonical", "runtime"),
        [
            ("xero.find_invoice", "xero__find_invoice"),
            ("gmail.send_reminder", "gmail__send_reminder"),
            ("bank.pay", "bank__pay"),
            ("my_crm.add_note_v2", "my_crm__add_note_v2"),
        ],
    )
    def test_round_trip(self, canonical: str, runtime: str) -> None:
        assert runtime_name(canonical) == runtime
        assert canonical_name(runtime) == canonical

    def test_lookup_by_runtime_name(self, registry: ToolRegistry) -> None:
        assert registry.by_runtime_name("xero__find_invoice").name == "xero.find_invoice"

    @pytest.mark.parametrize("name", ["xero.find_invoice", "xero_find_invoice", "xero__nothing"])
    def test_runtime_lookup_rejects_other_forms(self, registry: ToolRegistry, name: str) -> None:
        with pytest.raises(UnknownTool):
            registry.by_runtime_name(name)

    def test_canonical_lookup_rejects_runtime_name(self, registry: ToolRegistry) -> None:
        with pytest.raises(UnknownTool):
            registry.get("xero__find_invoice")

    def test_runtime_names_are_provider_safe(self, registry: ToolRegistry) -> None:
        import re

        for s in registry:
            assert re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", s.runtime_name)


class TestToolSpecValidation:
    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"name": "demo__act"}, "canonical"),
            ({"name": "demo.act__x"}, "canonical"),
            ({"description": " "}, "description is required"),
            ({"risk": "read", "idempotency": "vendor_key"}, "read tools use idempotency"),
            (
                {"risk": "money", "idempotency": "not_needed", "amount_arg": "amount"},
                "must declare how",
            ),
            ({"risk": "external_message", "idempotency": "reconcile"}, "recipient_arg"),
            (
                {"risk": "external_message", "idempotency": "reconcile", "recipient_arg": "nope"},
                "recipient_arg",
            ),
            ({"risk": "money"}, "amount_arg"),
            ({"risk": "money", "amount_arg": "to"}, "must be a Decimal"),
            ({"recipient_arg": "to"}, "only for external_message"),
            ({"amount_arg": "amount"}, "only for money"),
            ({"undo": "not a name"}, "undo"),
            ({"name": "a" * 40 + "." + "b" * 40}, "too long"),
        ],
    )
    def test_invalid_spec(self, overrides: dict[str, Any], message: str) -> None:
        with pytest.raises(ValueError, match=message):
            spec(**overrides)

    def test_args_model_must_forbid_extra(self) -> None:
        class Loose(BaseModel):
            x: int = 0

        with pytest.raises(ValueError, match="reject unknown fields"):
            spec(args_model=Loose)

    def test_duplicate_tool_rejected(self) -> None:
        with pytest.raises(ValueError, match="registered twice"):
            ToolRegistry([spec(), spec()])

    def test_undo_must_be_registered(self) -> None:
        with pytest.raises(ValueError, match="undo tool 'demo.revert' is not registered"):
            ToolRegistry([spec(undo="demo.revert")])
        ToolRegistry([spec(undo="demo.revert"), spec(name="demo.revert")])


class TestArguments:
    def test_unknown_argument_rejected(self, registry: ToolRegistry) -> None:
        with pytest.raises(InvalidArguments, match="cc: Extra inputs are not permitted"):
            registry.validate_args("gmail.send_reminder", {**REMINDER, "cc": "boss@x.ie"})

    def test_missing_argument_rejected(self, registry: ToolRegistry) -> None:
        with pytest.raises(InvalidArguments, match="invoice_id: Field required"):
            registry.validate_args("xero.find_invoice", {})

    def test_bad_email_rejected(self, registry: ToolRegistry) -> None:
        with pytest.raises(InvalidArguments, match="to:"):
            registry.validate_args("gmail.reply", {"to": "nobody", "subject": "s", "body": "b"})

    def test_unknown_tool(self, registry: ToolRegistry) -> None:
        with pytest.raises(UnknownTool):
            registry.validate_args("xero.void_invoice", {"invoice_id": "INV-1"})

    @pytest.mark.parametrize("amount", [6200, "6200", "6200.00", 6200.0, Decimal("6200.0")])
    def test_amount_normalised_to_cents(self, registry: ToolRegistry, amount: Any) -> None:
        args = registry.canonical_args("bank.pay", {**PAY, "amount": amount})
        assert args["amount"] == "6200.00"

    @pytest.mark.parametrize("amount", [0, -5, "12.345", "abc", True])
    def test_bad_amount_rejected(self, registry: ToolRegistry, amount: Any) -> None:
        with pytest.raises(InvalidArguments, match="amount"):
            registry.validate_args("bank.pay", {**PAY, "amount": amount})

    def test_only_euro(self, registry: ToolRegistry) -> None:
        with pytest.raises(InvalidArguments, match="currency"):
            registry.validate_args("bank.pay", {**PAY, "currency": "USD"})


class TestProposal:
    def test_proposal_from_trusted_context(self, registry: ToolRegistry) -> None:
        p = registry.proposal(CONTEXT, "call-7", "gmail.send_reminder", REMINDER, turn=0)
        assert p.tool == "gmail.send_reminder"
        assert p.risk == "external_message"  # from the registry, not the caller
        assert (p.client_id, p.agent_id, p.thread_id, p.run_id) == (
            "demo-client",
            "credit_control",
            "thread-1",
            "run-1",
        )
        assert p.actor_id == "credit_control" and p.policy_version == "credit-v1"
        assert p.action_id == "run-1:call-7"
        assert p.args == {**REMINDER}

    def test_money_proposal_holds_amount_as_string(self, registry: ToolRegistry) -> None:
        p = registry.proposal(CONTEXT, "c1", "bank.pay", {**PAY, "amount": 6200}, turn=0)
        assert p.args["amount"] == "6200.00"
        assert p.risk == "money"

    def test_same_call_same_digest(self, registry: ToolRegistry) -> None:
        a = registry.proposal(CONTEXT, "c1", "bank.pay", {**PAY, "amount": 6200}, turn=0)
        b = registry.proposal(CONTEXT, "c1", "bank.pay", {**PAY, "amount": "6200.00"}, turn=0)
        assert a.action_digest() == b.action_digest()

    def test_invalid_args_give_no_proposal(self, registry: ToolRegistry) -> None:
        with pytest.raises(InvalidArguments):
            registry.proposal(CONTEXT, "c1", "gmail.reply", {"to": "accounts@buyer.ie"}, turn=0)

    def test_runtime_name_is_not_accepted(self, registry: ToolRegistry) -> None:
        with pytest.raises(UnknownTool):
            registry.proposal(CONTEXT, "c1", "gmail__reply", {}, turn=0)

    def test_explicit_action_id_for_resumed_call(self, registry: ToolRegistry) -> None:
        p = registry.proposal(
            CONTEXT, "c1", "gmail.send_reminder", REMINDER, action_id="run-0:c1", turn=0
        )
        assert p.action_id == "run-0:c1"

    def test_action_id_includes_run(self) -> None:
        other_run = CONTEXT.model_copy(update={"run_id": "run-2"})
        assert action_id_for(CONTEXT, "pyd_ai_tool_call_id__x") != action_id_for(
            other_run, "pyd_ai_tool_call_id__x"
        )
        with pytest.raises(ValueError):
            action_id_for(CONTEXT, "")
