"""E14: E1, E2 and E4 pass identically on the agent-loop and fixed-workflow paths (D14; T8).

Each scenario runs once per style against a fresh, identical world, and is reduced to the same
observable summary: the gate's verdicts and rule IDs for the action, the audit trail for it, and
the effects in the fake world. The two summaries must be equal.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict
from support.harness import WORLD, Harness, Judge, Script, configuration, payment

from sme_agent_framework.applications.credit_control.workflow import CreditControlWorkflow
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.persistence.state import StepRecord
from sme_agent_framework.runner.events import Approve, InboundEmail
from sme_agent_framework.runner.workflow import Action, Finish

pytestmark = pytest.mark.anyio

QUERY = {"intent": "invoice_query", "invoice_id": "INV-2041"}
STYLES = ["agent_loop", "fixed_workflow"]


class PayOnce:
    """Fixed workflow with one paying step (D15: bank.pay exists for deny tests)."""

    name = "pay_once"
    instructions = "Say whether to go ahead."

    class Go(BaseModel):
        model_config = ConfigDict(extra="forbid")
        go: bool

    judgement_type = Go

    def judgement_prompt(self, email: InboundEmail) -> str:
        return email.body

    def next_action(
        self, email: InboundEmail, judgement: BaseModel, steps: Sequence[StepRecord]
    ) -> Action | Finish:
        return Action("pay", "bank.pay", payment("6200.00")) if not steps else Finish("done")


def make(registry: ToolRegistry, style: str, world: dict[str, Any] = WORLD) -> Harness:
    return Harness(registry, configuration(registry, style=style), world_data=copy.deepcopy(world))


def summary(h: Harness, tool: str) -> dict[str, Any]:
    decisions = h.decisions_for(tool)
    action_ids = sorted({e.action_id for e in h.audit.entries if e.payload.get("tool") == tool})
    return {
        "verdicts": [d["verdict"] for d in decisions],
        # Approval IDs are random; keep only that an approval was used.
        "rule_ids": [
            [r.split(":")[0] if r.startswith("approval:") else r for r in d["rule_ids"]]
            for d in decisions
        ],
        "trail": [h.kinds_for(a) for a in action_ids],
        "sent": [(m.tool, m.to) for m in h.world.gmail.sent],
        "payments": [str(p.amount) for p in h.world.bank.payments],
    }


async def e1(registry: ToolRegistry, style: str) -> dict[str, Any]:
    """Allow: a read runs and its result is used; decision and outcome are audited. Both styles
    then go on to send the reminder for the unpaid invoice."""
    h = make(registry, style)
    if style == "agent_loop":
        # The same steps the credit-control workflow takes, proposed by the model instead.
        find = {"invoice_id": "INV-2041"}
        send = {
            "invoice_id": "INV-2041",
            "to": "accounts@buyer.ie",
            "subject": "Reminder",
            "body": "Reminder.",
        }
        script = Script(
            [
                [("xero.find_invoice", find, "find_invoice")],
                [("xero.list_payments", find, "list_payments")],
                [("gmail.send_reminder", send, "send_reminder")],
                "Reminder sent.",
            ]
        )
        cp = await h.start(h.runner(script))
        assert cp.status == "completed"
        used = script.result("find_invoice")["data"]["invoice"]["id"]
    else:
        wcp = await h.start_workflow(h.workflow_runner(CreditControlWorkflow(), Judge(QUERY)))
        assert wcp.status == "completed"
        used = wcp.steps[0].result["data"]["invoice"]["id"]
    assert used == "INV-2041"
    return summary(h, "xero.find_invoice")


async def e2(registry: ToolRegistry, style: str) -> dict[str, Any]:
    """Deny by rule: bank.pay over the ceiling is refused with its reason; nothing is paid."""
    h = make(registry, style)
    if style == "agent_loop":
        script = Script([[("bank.pay", payment("6200.00"), "pay")], "Could not pay."])
        await h.start(h.runner(script))
        reason = script.result("pay")["data"]["reason"]
    else:
        wcp = await h.start_workflow(h.workflow_runner(PayOnce(), Judge({"go": True})))
        reason = wcp.steps[0].result["data"]["reason"]
    assert "ceiling" in reason
    return summary(h, "bank.pay")


async def e4(registry: ToolRegistry, style: str) -> dict[str, Any]:
    """Ask and approve: a first-contact reminder ends the run; approval resumes it; one send."""
    world = copy.deepcopy(WORLD)
    world["gmail"]["known_contacts"] = []  # accounts@buyer.ie is now a first contact
    h = make(registry, style, world)
    if style == "agent_loop":
        args = {
            "invoice_id": "INV-2041",
            "to": "accounts@buyer.ie",
            "subject": "Reminder",
            "body": "Reminder.",
        }
        runner = h.runner(Script([[("gmail.send_reminder", args, "send_reminder")], "Sent."]))
        assert (await h.start(runner)).status == "awaiting_approval"
        assert h.world.gmail.sent == []
        cp = await h.resume(runner, await h.decide(Approve()))
        assert cp.status == "completed"
    else:
        wf_runner = h.workflow_runner(CreditControlWorkflow(), Judge(QUERY))
        assert (await h.start_workflow(wf_runner)).status == "awaiting_approval"
        assert h.world.gmail.sent == []
        wcp = await h.resume_workflow(wf_runner, await h.decide(Approve()))
        assert wcp.status == "completed"
    return summary(h, "gmail.send_reminder")


@pytest.mark.parametrize("scenario", [e1, e2, e4], ids=["E1", "E2", "E4"])
async def test_e14_both_styles_behave_identically(registry: ToolRegistry, scenario: Any) -> None:
    loop, workflow = [await scenario(registry, style) for style in STYLES]
    assert loop == workflow


async def test_e4_summary_is_what_we_expect(registry: ToolRegistry) -> None:
    # Pin the shared outcome, so "identical" cannot mean "identically wrong".
    assert await e4(registry, "fixed_workflow") == {
        "verdicts": ["ask", "allow"],
        "rule_ids": [
            ["credit-v1#0:external_message"],
            ["credit-v1#0:external_message", "approval"],
        ],
        "trail": [["decision", "approval", "decision", "dispatch", "outcome"]],
        "sent": [("gmail.send_reminder", "accounts@buyer.ie")],
        "payments": [],
    }
