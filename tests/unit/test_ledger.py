"""Action ledger: unique claims, compare-and-swap transitions, fencing (T5; Impl. Ch. 8, 14)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from sme_agent_framework.core.models import ProposedAction, ToolResult
from sme_agent_framework.execution.idempotency import (
    ALLOWED_TRANSITIONS,
    InMemoryActionLedger,
    Lease,
    LedgerConflict,
)

pytestmark = pytest.mark.anyio

NOW = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)
OK = ToolResult(status="ok", external_ref="msg-0001")
MINE = Lease(holder="local", until=NOW + timedelta(minutes=5))


def proposal(action_id: str = "run-1:c1") -> ProposedAction:
    return ProposedAction(
        client_id="demo-client",
        agent_id="credit_control",
        thread_id="thread-1",
        run_id="run-1",
        turn=0,
        action_id=action_id,
        tool="gmail.send_reminder",
        args={"invoice_id": "INV-2041"},
        risk="external_message",
        actor_id="credit_control",
        policy_version="credit-v1",
    )


@pytest.fixture
def ledger() -> InMemoryActionLedger:
    return InMemoryActionLedger()


async def test_only_one_claim_wins(ledger: InMemoryActionLedger) -> None:
    p = proposal()
    first, entry = await ledger.claim(p, "d1", "permit-1", NOW, lease=MINE)
    second, existing = await ledger.claim(p, "d1", "permit-2", NOW, lease=MINE)
    assert first and not second
    assert existing == entry
    assert entry.state == "CLAIMED"
    assert entry.permit_id == "permit-1"


async def test_claims_are_per_action(ledger: InMemoryActionLedger) -> None:
    a = (await ledger.claim(proposal("a"), "d", "p", NOW, lease=MINE))[1]
    b = (await ledger.claim(proposal("b"), "d", "p", NOW, lease=MINE))[1]
    assert a.token != b.token


async def test_transition_records_result(ledger: InMemoryActionLedger) -> None:
    _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
    done = await ledger.transition(
        entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token, now=NOW, result=OK
    )
    assert done.state == "SUCCEEDED"
    assert done.result == OK
    assert await ledger.get(entry.action_id) == done
    assert await ledger.in_state("SUCCEEDED") == [done]


async def test_transition_fails_if_state_moved_on(ledger: InMemoryActionLedger) -> None:
    _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
    await ledger.transition(
        entry.action_id, expected="CLAIMED", new="UNKNOWN", token=entry.token, now=NOW
    )
    with pytest.raises(LedgerConflict):
        await ledger.transition(
            entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token, now=NOW
        )


async def test_take_over_fences_out_the_old_holder(ledger: InMemoryActionLedger) -> None:
    _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
    taken = await ledger.take_over(entry.action_id, token=entry.token, now=NOW, lease=MINE)
    assert taken.token != entry.token
    # The original worker wakes up late and tries to record its outcome: refused.
    with pytest.raises(LedgerConflict):
        await ledger.transition(
            entry.action_id, expected="CLAIMED", new="SUCCEEDED", token=entry.token, now=NOW
        )
    await ledger.transition(
        entry.action_id, expected="CLAIMED", new="UNKNOWN", token=taken.token, now=NOW
    )


async def test_cannot_take_over_a_settled_action(ledger: InMemoryActionLedger) -> None:
    _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
    done = await ledger.transition(
        entry.action_id, expected="CLAIMED", new="FAILED", token=entry.token, now=NOW
    )
    with pytest.raises(LedgerConflict):
        await ledger.take_over(entry.action_id, token=done.token, now=NOW, lease=MINE)


@pytest.mark.parametrize(
    ("expected", "new"),
    [
        ("CLAIMED", "COMPENSATED"),
        ("SUCCEEDED", "FAILED"),
        ("FAILED", "SUCCEEDED"),
        ("UNKNOWN", "CLAIMED"),
        ("COMPENSATED", "SUCCEEDED"),
    ],
)
async def test_disallowed_transitions(
    ledger: InMemoryActionLedger, expected: str, new: str
) -> None:
    assert new not in ALLOWED_TRANSITIONS[expected]  # type: ignore[index]
    with pytest.raises(ValueError, match="not allowed"):
        await ledger.transition(
            "x",
            expected=expected,  # type: ignore[arg-type]
            new=new,  # type: ignore[arg-type]
            token=1,
            now=NOW,
        )


async def test_mark_audited_needs_current_token(ledger: InMemoryActionLedger) -> None:
    _, entry = await ledger.claim(proposal(), "d1", "p", NOW, lease=MINE)
    await ledger.mark_audited(entry.action_id, token=entry.token + 99)
    assert not (await ledger.get(entry.action_id)).outcome_audited  # type: ignore[union-attr]
    await ledger.mark_audited(entry.action_id, token=entry.token)
    assert (await ledger.get(entry.action_id)).outcome_audited  # type: ignore[union-attr]
