"""AuditSink implementations (Impl. Ch. 15; D11, D16).

T4 provides the in-memory sink used by unit tests and the in-memory harness. T6 adds the
append-only, hash-chained Postgres table. Either way, a caller that cannot record its decision
must not act.
"""

from __future__ import annotations

from sme_agent_framework.core.models import AuditEntry


class AuditUnavailable(RuntimeError):
    """The audit log could not record an entry."""


class InMemoryAuditSink:
    """Keeps entries in a list. Set ``failing = True`` to simulate an audit outage."""

    def __init__(self) -> None:
        self.entries: list[AuditEntry] = []
        self.failing = False

    async def append(self, entry: AuditEntry) -> None:
        if self.failing:
            raise AuditUnavailable("audit log unavailable")
        self.entries.append(entry)

    def of_kind(self, kind: str) -> list[AuditEntry]:
        return [e for e in self.entries if e.kind == kind]
