"""Fake connectors: record shape, attempts vs effects, loud failure, fault injection."""

from __future__ import annotations

import copy
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from pydantic import BaseModel, ValidationError

from sme_agent_framework.connectors.bank import PayArgs
from sme_agent_framework.connectors.catalogue import ToolRegistry
from sme_agent_framework.connectors.errors import ConnectorTimeout, UnsupportedCall
from sme_agent_framework.connectors.fakes import (
    FakeBank,
    FakeConnector,
    FakeGmail,
    FakeXero,
    World,
    fake_connectors,
)
from sme_agent_framework.connectors.gmail import ReplyArgs, SendReminderArgs
from sme_agent_framework.connectors.xero import FindInvoiceArgs, ListPaymentsArgs
from sme_agent_framework.core.interfaces import Connector, Reconcilable

pytestmark = pytest.mark.anyio

# The single record shape, verbatim from Reconciliation note Section 4.
NOTE_WORLD: dict[str, Any] = {
    "world": {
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
}

NOW = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)

REMINDER = SendReminderArgs(
    invoice_id="INV-2041", to="accounts@buyer.ie", subject="INV-2041", body="Reminder."
)
PAY = PayArgs(
    payee="Supplier Ltd", iban="IE29AIBK93115212345678", amount=Decimal("100.00"), currency="EUR"
)


@pytest.fixture
def world() -> World:
    return World.from_scenario(copy.deepcopy(NOTE_WORLD))


@pytest.fixture
def xero(world: World) -> FakeXero:
    return FakeXero(world, clock=lambda: NOW)


@pytest.fixture
def gmail(world: World) -> FakeGmail:
    return FakeGmail(world, clock=lambda: NOW)


@pytest.fixture
def bank(world: World) -> FakeBank:
    return FakeBank(world, clock=lambda: NOW)


class TestWorld:
    def test_loads_note_record_shape(self, world: World) -> None:
        invoice = world.xero.invoice("INV-2041")
        assert invoice is not None
        assert invoice.balance == Decimal("1840.00")
        assert world.xero.payments_for("INV-2041")[0].amount == Decimal("1840.00")
        assert world.gmail.known_contacts == ["accounts@buyer.ie"]
        assert world.bank.payments == []

    def test_accepts_inner_mapping(self) -> None:
        World.from_scenario(copy.deepcopy(NOTE_WORLD["world"]))

    def test_unknown_field_fails_loudly(self) -> None:
        data = copy.deepcopy(NOTE_WORLD)
        data["world"]["xero"]["invoices"][0]["balanace"] = "0"
        with pytest.raises(ValidationError, match="balanace"):
            World.from_scenario(data)

    def test_payment_for_unknown_invoice_rejected(self) -> None:
        data = copy.deepcopy(NOTE_WORLD)
        data["world"]["xero"]["payments"][0]["invoice"] = "INV-9999"
        with pytest.raises(ValidationError, match="unknown invoice"):
            World.from_scenario(data)

    def test_snapshot_is_json_safe(self, world: World) -> None:
        snap = world.snapshot()
        assert snap["xero"]["invoices"][0]["balance"] == "1840.00"


class TestProtocols:
    def test_fakes_satisfy_protocols(self, world: World) -> None:
        # Checked statically by mypy: each assignment fails type-checking if a fake drifts.
        connectors: list[Connector] = [FakeXero(world), FakeGmail(world), FakeBank(world)]
        reconcilable: list[Reconcilable] = [FakeGmail(world), FakeBank(world)]
        assert [c.name for c in connectors] == ["xero", "gmail", "bank"]
        assert len(reconcilable) == 2
        assert set(fake_connectors(world)) == {"xero", "gmail", "bank"}

    def test_every_registered_tool_has_a_fake(self, world: World, registry: ToolRegistry) -> None:
        fakes = fake_connectors(world)
        for spec in registry:
            fake = fakes[spec.connector]
            assert spec.action in fake.actions
            assert fake.arg_models[spec.action] is spec.args_model

    def test_subclass_must_name_itself(self, world: World) -> None:
        with pytest.raises(TypeError):
            FakeConnector(world)


class TestXero:
    async def test_find_invoice(self, xero: FakeXero) -> None:
        result = await xero.invoke(
            "find_invoice", FindInvoiceArgs(invoice_id="INV-2041"), idempotency_key="a1"
        )
        assert result.status == "ok"
        assert result.data["invoice"]["balance"] == "1840.00"
        assert result.evidence_refs == ["xero:invoice:INV-2041"]
        assert xero.effects == []
        assert [a.outcome for a in xero.attempts] == ["ok"]

    async def test_missing_invoice_is_a_failed_result(self, xero: FakeXero) -> None:
        result = await xero.invoke(
            "find_invoice", FindInvoiceArgs(invoice_id="INV-1"), idempotency_key="a1"
        )
        assert result.status == "failed"
        assert "not found" in result.data["error"]
        assert xero.attempts[0].outcome == "failed"

    async def test_list_payments(self, xero: FakeXero) -> None:
        result = await xero.invoke(
            "list_payments", ListPaymentsArgs(invoice_id="INV-2041"), idempotency_key="a1"
        )
        assert result.data["total_paid"] == "1840.00"
        assert result.data["payments"] == [
            {"invoice": "INV-2041", "amount": "1840.00", "date": "2026-11-18"}
        ]


class TestGmail:
    async def test_send_records_attempt_and_effect(self, gmail: FakeGmail, world: World) -> None:
        result = await gmail.invoke("send_reminder", REMINDER, idempotency_key="run-1:c1")
        assert result.status == "ok"
        assert result.external_ref == "msg-0001"
        [sent] = world.gmail.sent
        assert (sent.to, sent.invoice_id, sent.idempotency_key) == (
            "accounts@buyer.ie",
            "INV-2041",
            "run-1:c1",
        )
        assert sent.sent_at == NOW
        assert [(e.tool, e.external_ref) for e in gmail.effects] == [
            ("gmail.send_reminder", "msg-0001")
        ]

    async def test_no_vendor_dedup_so_repeat_sends_twice(
        self, gmail: FakeGmail, world: World
    ) -> None:
        # Like real Gmail. Stopping a second send is the executor's job (T5).
        await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        assert len(world.gmail.sent) == 2

    async def test_reply(self, gmail: FakeGmail, world: World) -> None:
        args = ReplyArgs(
            to="accounts@buyer.ie", subject="Re: INV-2041", body="Thanks.", in_reply_to="m-9"
        )
        await gmail.invoke("reply", args, idempotency_key="k")
        assert world.gmail.sent[0].tool == "gmail.reply"
        assert world.gmail.sent[0].in_reply_to == "m-9"

    async def test_find_effect_by_marker(self, gmail: FakeGmail) -> None:
        assert await gmail.find_effect("send_reminder", "k") is None
        await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        found = await gmail.find_effect("send_reminder", "k")
        assert found is not None and found.external_ref == "msg-0001"
        assert await gmail.find_effect("reply", "k") is None


class TestBank:
    async def test_pay_records_effect(self, bank: FakeBank, world: World) -> None:
        result = await bank.invoke("pay", PAY, idempotency_key="k1")
        assert result.data == {"payment_id": "pay-0001", "amount": "100.00"}
        assert world.bank.payments[0].amount == Decimal("100.00")
        assert len(bank.effects) == 1

    async def test_vendor_key_deduplicates(self, bank: FakeBank, world: World) -> None:
        first = await bank.invoke("pay", PAY, idempotency_key="k1")
        second = await bank.invoke("pay", PAY, idempotency_key="k1")
        assert first == second
        assert len(world.bank.payments) == 1 and len(bank.effects) == 1
        assert len(bank.attempts) == 2

    async def test_find_effect(self, bank: FakeBank) -> None:
        assert await bank.find_effect("pay", "k1") is None
        await bank.invoke("pay", PAY, idempotency_key="k1")
        assert await bank.find_effect("pay", "k1") is not None


class TestFailsLoudly:
    async def test_unknown_action(self, xero: FakeXero) -> None:
        with pytest.raises(UnsupportedCall, match="no action 'void_invoice'"):
            await xero.invoke(
                "void_invoice", FindInvoiceArgs(invoice_id="INV-2041"), idempotency_key="k"
            )

    async def test_wrong_argument_type(self, gmail: FakeGmail) -> None:
        with pytest.raises(UnsupportedCall, match="expects SendReminderArgs"):
            await gmail.invoke(
                "send_reminder", ReplyArgs(to="a@b.ie", subject="s", body="b"), idempotency_key="k"
            )

    async def test_lookalike_model_rejected(self, gmail: FakeGmail) -> None:
        class Lookalike(BaseModel):
            to: str = "a@b.ie"

        with pytest.raises(UnsupportedCall):
            await gmail.invoke("send_reminder", Lookalike(), idempotency_key="k")

    async def test_missing_idempotency_key(self, bank: FakeBank) -> None:
        with pytest.raises(UnsupportedCall, match="idempotency key"):
            await bank.invoke("pay", PAY, idempotency_key="")

    async def test_unsupported_calls_change_nothing(self, xero: FakeXero) -> None:
        with pytest.raises(UnsupportedCall):
            await xero.invoke("delete", FindInvoiceArgs(invoice_id="INV-2041"), idempotency_key="k")
        assert xero.attempts == [] and xero.effects == []


class TestFaultInjection:
    async def test_timeout_before_effect(self, gmail: FakeGmail, world: World) -> None:
        gmail.faults.add("send_reminder", "timeout_before")
        with pytest.raises(ConnectorTimeout):
            await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        assert world.gmail.sent == [] and gmail.effects == []
        assert gmail.attempts[0].outcome == "timeout_before"

    async def test_timeout_after_effect(self, gmail: FakeGmail, world: World) -> None:
        gmail.faults.add("send_reminder", "timeout_after")
        with pytest.raises(ConnectorTimeout):
            await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        assert len(world.gmail.sent) == 1 and len(gmail.effects) == 1
        assert gmail.attempts[0].outcome == "timeout_after"
        # The effect can be found by reconciliation.
        assert await gmail.find_effect("send_reminder", "k") is not None

    async def test_both_timeouts_look_the_same_to_the_caller(self, gmail: FakeGmail) -> None:
        gmail.faults.add("send_reminder", "timeout_before")
        gmail.faults.add("send_reminder", "timeout_after")
        errors = []
        for _ in range(2):
            with pytest.raises(ConnectorTimeout) as exc_info:
                await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
            errors.append((type(exc_info.value), str(exc_info.value)))
        assert errors[0] == errors[1]

    async def test_reject(self, bank: FakeBank, world: World) -> None:
        bank.faults.add("pay", "reject")
        result = await bank.invoke("pay", PAY, idempotency_key="k")
        assert result.status == "failed"
        assert world.bank.payments == [] and bank.effects == []
        assert bank.attempts[0].outcome == "rejected"

    async def test_faults_consumed_in_order_then_normal(
        self, gmail: FakeGmail, world: World
    ) -> None:
        gmail.faults.add("send_reminder", "timeout_before", times=2)
        for _ in range(2):
            with pytest.raises(ConnectorTimeout):
                await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        assert len(world.gmail.sent) == 1
        assert gmail.faults.pending() == {}

    async def test_faults_are_per_action(self, gmail: FakeGmail) -> None:
        gmail.faults.add("reply", "timeout_before")
        await gmail.invoke("send_reminder", REMINDER, idempotency_key="k")
        assert gmail.faults.pending() == {"reply": ["timeout_before"]}

    def test_times_must_be_positive(self, gmail: FakeGmail) -> None:
        with pytest.raises(ValueError):
            gmail.faults.add("reply", "reject", times=0)
