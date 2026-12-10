"""Audit hash chain: canonical encoding and verification, without a database (T6)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from sme_agent_framework.audit.chain import (
    GENESIS,
    ChainVerifier,
    StoredEntry,
    canonical_entry,
    entry_hash,
)
from sme_agent_framework.core.models import AuditEntry

NOW = datetime(2026, 12, 7, 10, 0, 0, 123456, tzinfo=UTC)


def entry(**overrides: Any) -> AuditEntry:
    fields: dict[str, Any] = {
        "kind": "decision",
        "client_id": "demo-client",
        "agent_id": "credit_control",
        "thread_id": "thread-1",
        "run_id": "run-1",
        "action_id": "run-1:c1",
        "policy_version": "credit-v1",
        "payload": {"verdict": "allow", "args": {"amount": "1840.00", "to": "café@buyer.ie"}},
        "created_at": NOW,
    }
    return AuditEntry(**(fields | overrides))


def chain(*entries: AuditEntry) -> list[StoredEntry]:
    out: list[StoredEntry] = []
    prev = GENESIS
    for seq, e in enumerate(entries, start=1):
        h = entry_hash(prev, seq, e)
        out.append(StoredEntry(seq, prev, h, e))
        prev = h
    return out


def verify(stored: list[StoredEntry]) -> ChainVerifier:
    v = ChainVerifier()
    for s in stored:
        v.add(s)
    return v


class TestCanonical:
    def test_deterministic_and_key_order_independent(self) -> None:
        a = entry(payload={"b": 1, "a": {"y": "2", "x": None}})
        b = entry(payload={"a": {"x": None, "y": "2"}, "b": 1})
        assert canonical_entry(1, a) == canonical_entry(1, b)
        assert entry_hash(GENESIS, 1, a) == entry_hash(GENESIS, 1, b)

    def test_same_instant_in_another_zone_hashes_the_same(self) -> None:
        dublin_summer = timezone(timedelta(hours=1))
        later = entry(created_at=NOW.astimezone(dublin_summer))
        assert entry_hash(GENESIS, 1, later) == entry_hash(GENESIS, 1, entry())

    def test_unicode_kept_as_utf8(self) -> None:
        assert "café".encode() in canonical_entry(1, entry())

    @pytest.mark.parametrize(
        "change",
        [
            {"kind": "outcome"},
            {"client_id": "other"},
            {"agent_id": "other"},
            {"thread_id": "thread-2"},
            {"run_id": "run-2"},
            {"action_id": "run-1:c2"},
            {"policy_version": "credit-v2"},
            {"payload": {"verdict": "deny"}},
            {"created_at": NOW + timedelta(microseconds=1)},
        ],
    )
    def test_every_field_is_covered(self, change: dict[str, Any]) -> None:
        assert entry_hash(GENESIS, 1, entry(**change)) != entry_hash(GENESIS, 1, entry())

    def test_seq_and_prev_hash_are_covered(self) -> None:
        base = entry_hash(GENESIS, 1, entry())
        assert entry_hash(GENESIS, 2, entry()) != base
        assert entry_hash(b"\x01" * 32, 1, entry()) != base

    def test_rejects_bad_inputs(self) -> None:
        with pytest.raises(ValueError, match="start at 1"):
            canonical_entry(0, entry())
        with pytest.raises(ValueError, match="32 bytes"):
            entry_hash(b"short", 1, entry())


class TestVerifier:
    def test_intact_chain(self) -> None:
        v = verify(chain(entry(), entry(kind="dispatch"), entry(kind="outcome")))
        assert v.report.ok
        assert v.report.entries == 3
        assert v.report.head_seq == 3

    def test_empty_chain_is_ok(self) -> None:
        assert ChainVerifier().report.ok

    def test_altered_entry_detected(self) -> None:
        stored = chain(entry(), entry(kind="dispatch"), entry(kind="outcome"))
        tampered = entry(kind="dispatch", payload={"verdict": "deny"})
        stored[1] = StoredEntry(2, stored[1].prev_hash, stored[1].entry_hash, tampered)
        problems = verify(stored).report.problems
        assert [(p.seq, p.problem.split(":")[0]) for p in problems] == [(2, "entry altered")]

    def test_removed_entry_detected(self) -> None:
        stored = chain(entry(), entry(kind="dispatch"), entry(kind="outcome"))
        del stored[1]
        problems = verify(stored).report.problems
        assert {p.problem.split(":")[0] for p in problems} == {"sequence gap", "link broken"}
        assert all(p.seq == 3 for p in problems)

    def test_rewritten_chain_with_recomputed_hashes_breaks_at_the_rewrite(self) -> None:
        # Rewriting entry 2 and recomputing its hash still breaks the link to entry 3.
        stored = chain(entry(), entry(kind="dispatch"), entry(kind="outcome"))
        forged = entry(kind="dispatch", payload={"verdict": "deny"})
        stored[1] = StoredEntry(
            2, stored[1].prev_hash, entry_hash(stored[1].prev_hash, 2, forged), forged
        )
        problems = verify(stored).report.problems
        assert [(p.seq, p.problem.split(":")[0]) for p in problems] == [(3, "link broken")]
