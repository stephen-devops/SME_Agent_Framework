"""In-memory fakes using the single record shape (Reconciliation note Section 4).

Fakes record attempts and confirmed effects separately, fail loudly on unsupported calls and
support fault injection (timeout before / after the effect, rejection). See ``base``.
"""

from __future__ import annotations

from sme_agent_framework.connectors.fakes.bank import FakeBank
from sme_agent_framework.connectors.fakes.base import Attempt, Clock, Effect, FakeConnector, utc_now
from sme_agent_framework.connectors.fakes.gmail import FakeGmail
from sme_agent_framework.connectors.fakes.world import World
from sme_agent_framework.connectors.fakes.xero import FakeXero


def fake_connectors(world: World, clock: Clock = utc_now) -> dict[str, FakeConnector]:
    """One fake per Phase 1 connector, all sharing ``world``, keyed by connector name."""
    return {
        "xero": FakeXero(world, clock),
        "gmail": FakeGmail(world, clock),
        "bank": FakeBank(world, clock),
    }


__all__ = [
    "Attempt",
    "Effect",
    "FakeBank",
    "FakeConnector",
    "FakeGmail",
    "FakeXero",
    "World",
    "fake_connectors",
]
