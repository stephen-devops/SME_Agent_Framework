"""Hash chain for audit entries (T6; Impl. Ch. 15).

``entry_hash = SHA-256(prev_hash || canonical_entry_bytes)``. The first entry links to
``GENESIS`` (32 zero bytes). The canonical bytes are the entry's fields and its sequence number as
sorted, compact, UTF-8 JSON, with ``created_at`` in UTC, so the same entry always hashes the same
way, whichever time zone or key order it arrived in, and whether it is being written or verified.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import UTC
from typing import Any

from sme_agent_framework.core.models import AuditEntry, canonical_json

GENESIS = bytes(32)
HASH_SIZE = 32


def canonical_entry(seq: int, entry: AuditEntry) -> bytes:
    if seq < 1:
        raise ValueError("audit sequence numbers start at 1")
    if entry.created_at.tzinfo is None:
        raise ValueError("audit entries need a timezone-aware created_at")
    record: dict[str, Any] = {
        "seq": seq,
        "kind": entry.kind,
        "client_id": entry.client_id,
        "agent_id": entry.agent_id,
        "thread_id": entry.thread_id,
        "run_id": entry.run_id,
        "action_id": entry.action_id,
        "policy_version": entry.policy_version,
        "created_at": entry.created_at.astimezone(UTC).isoformat(timespec="microseconds"),
        "payload": entry.payload,
    }
    return canonical_json(record)


def entry_hash(prev_hash: bytes, seq: int, entry: AuditEntry) -> bytes:
    if len(prev_hash) != HASH_SIZE:
        raise ValueError("prev_hash must be 32 bytes")
    return hashlib.sha256(prev_hash + canonical_entry(seq, entry)).digest()


@dataclass(frozen=True)
class StoredEntry:
    """An entry as recorded, with its place in the chain."""

    seq: int
    prev_hash: bytes
    entry_hash: bytes
    entry: AuditEntry


@dataclass(frozen=True)
class ChainProblem:
    seq: int
    problem: str


@dataclass
class ChainReport:
    """Result of checking a chain from its start. ``ok`` only if no problem was found."""

    entries: int = 0
    head_seq: int = 0
    head_hash: bytes = GENESIS
    problems: list[ChainProblem] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems


class ChainVerifier:
    """Feed entries in sequence order; collects every problem rather than stopping at the first."""

    def __init__(self) -> None:
        self.report = ChainReport()
        self._expected_seq = 1
        self._prev = GENESIS

    def add(self, stored: StoredEntry) -> None:
        r = self.report
        if stored.seq != self._expected_seq:
            r.problems.append(
                ChainProblem(
                    stored.seq,
                    f"sequence gap: expected {self._expected_seq}, found {stored.seq}",
                )
            )
        if stored.prev_hash != self._prev:
            r.problems.append(ChainProblem(stored.seq, "link broken: prev_hash does not match"))
        if entry_hash(stored.prev_hash, stored.seq, stored.entry) != stored.entry_hash:
            r.problems.append(ChainProblem(stored.seq, "entry altered: hash does not match"))
        r.entries += 1
        r.head_seq = stored.seq
        r.head_hash = stored.entry_hash
        self._expected_seq = stored.seq + 1
        self._prev = stored.entry_hash
