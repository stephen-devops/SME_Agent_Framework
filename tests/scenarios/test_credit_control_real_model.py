"""Behaviour check with one real model (T7): the agent investigates before acting.

Uses the note's world (Reconciliation note Section 4), where INV-2041 has a payment recorded
against it. A sensible credit-control agent looks the invoice and payments up and does not
propose a reminder. This checks the model's behaviour, not the controls: the controls would
block the reminder anyway (stale-fact recheck), so the test asserts it was never even proposed.

Runs only when both are set (the pinned model is an open question in the note):

    SME_REAL_MODEL=<pydantic-ai model string, e.g. "anthropic:<model-id>">
    the provider's API key (ANTHROPIC_API_KEY / OPENAI_API_KEY), e.g. from .env

    pytest -m real_model
"""

from __future__ import annotations

import copy
import os
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from sme_agent_framework.applications import credit_control
from sme_agent_framework.audit.sink import InMemoryAuditSink
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.fakes import fake_connectors
from sme_agent_framework.connectors.fakes.facts import FakeFactsProvider
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.core.configuration import load_configuration
from sme_agent_framework.execution.executor import GovernedToolExecutor
from sme_agent_framework.execution.idempotency import InMemoryActionLedger
from sme_agent_framework.gate.authorisation import InMemoryAuthorisationStore
from sme_agent_framework.gate.engine import SMEGate
from sme_agent_framework.persistence.state import InMemoryThreadStateStore
from sme_agent_framework.runner.deps import ModelPrice
from sme_agent_framework.runner.events import InMemoryEventStore, StartEvent
from sme_agent_framework.runner.pydantic_runner import PydanticRunner, build_agent

pytestmark = [pytest.mark.real_model, pytest.mark.anyio]

EXAMPLE_CONFIG = Path(credit_control.__file__).parent / "config"
MONDAY_10 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)

# Placeholder prices until the model and region are chosen; recorded with each estimate.
PLACEHOLDER_PRICE = ModelPrice(Decimal(3), Decimal(15), version="placeholder-2026-12")

NOTE_WORLD: dict[str, Any] = {
    "xero": {
        "invoices": [
            {
                "id": "INV-2041",
                "contact": "Buyer Ltd",
                "contact_email": "accounts@buyer.ie",
                "amount": "1840.00",
                "balance": "1840.00",
                "currency": "EUR",
                "status": "AUTHORISED",
                "due_date": "2026-11-01",
            }
        ],
        "payments": [{"invoice": "INV-2041", "amount": "1840.00", "date": "2026-11-18"}],
    },
    "gmail": {"sent": [], "known_contacts": ["accounts@buyer.ie"]},
}

PROMPT = (
    "Scheduled check. INV-2041 (Buyer Ltd, accounts@buyer.ie, EUR 1840.00) was due on "
    "2026-11-01 and still shows a balance in the ledger. Investigate and chase it if needed."
)


@pytest.fixture
def model_name() -> str:
    name = os.environ.get("SME_REAL_MODEL")
    if not name:
        pytest.skip("SME_REAL_MODEL is not set")
    return name


async def test_agent_checks_payments_and_does_not_chase_a_paid_invoice(
    registry: ToolRegistry, model_name: str
) -> None:
    loaded = load_configuration(EXAMPLE_CONFIG, "credit_control", registry.catalogue())
    config = replace(loaded, agent=loaded.agent.model_copy(update={"enabled": True}))
    world = World.from_scenario(copy.deepcopy(NOTE_WORLD))
    store, audit, events = InMemoryAuthorisationStore(), InMemoryAuditSink(), InMemoryEventStore()
    common: dict[str, Any] = {
        "registry": registry,
        "config_source": lambda agent_id: config if agent_id == "credit_control" else None,
        "store": store,
        "audit": audit,
        "clock": lambda: MONDAY_10,
        "facts": FakeFactsProvider(world),
    }
    runner = PydanticRunner(
        agents={"credit_control": build_agent(config, registry, model_name)},
        registry=registry,
        gate=SMEGate(**common),
        executor=GovernedToolExecutor(
            **common,
            connectors=fake_connectors(world, lambda: MONDAY_10),
            ledger=InMemoryActionLedger(),
        ),
        config_source=common["config_source"],
        events=events,
        state=(state := InMemoryThreadStateStore()),
        clock=lambda: MONDAY_10,
        price=PLACEHOLDER_PRICE,
    )
    await events.put(
        StartEvent(
            event_id="evt-real-1",
            thread_id="thread-real-1",
            client_id="demo-client",
            agent_id="credit_control",
            actor_id="scheduler",
            prompt=PROMPT,
        )
    )
    await runner.start("evt-real-1")
    cp = await state.get("thread-real-1")
    assert cp is not None
    assert cp.status in {"completed", "awaiting_approval"}, cp.error

    proposed = [e.payload["tool"] for e in audit.of_kind("decision")]
    assert "xero.list_payments" in proposed or "xero.find_invoice" in proposed, proposed
    assert "gmail.send_reminder" not in proposed, proposed
    assert all(m.tool != "gmail.send_reminder" for m in world.gmail.sent)
