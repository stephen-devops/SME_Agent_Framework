"""Worker process building blocks (Phase 2, P2-2; DBOS GO condition 1).

A worker is one OS process that runs segments as DBOS workflows over the Postgres stores. If it
dies (``kill -9``), nothing it held in memory matters: the next worker opens the same stores,
``DBOS.launch()`` recovers every segment left PENDING, and the action ledger makes sure an
interrupted send is reconciled with the vendor, never sent again (T10 Section 4.3).

This module holds the parts of that which do not depend on a particular application:

* ``RuntimeStores``: every store a worker needs, each component's store under its own database
  role (migration 0002), or all in memory for the harness (D17);
* ``run_segment``: restart-safe start of a segment. Running the same command again after a crash
  attaches to the workflow DBOS is recovering instead of starting a second one.

The process entry point that feeds a worker its events arrives with intake (P2-3). Until then the
kill tests drive a worker process directly (``tests/support/kill_worker.py``).
"""

from __future__ import annotations

from dataclasses import dataclass, field

from dbos import DBOS, WorkflowHandleAsync, error

from sme_agent_framework.execution.idempotency import ActionLedger, InMemoryActionLedger
from sme_agent_framework.execution.postgres_ledger import PostgresActionLedger
from sme_agent_framework.gate.authorisation import AuthorisationStore, InMemoryAuthorisationStore
from sme_agent_framework.gate.postgres_authorisation import PostgresAuthorisationStore
from sme_agent_framework.persistence.dbos_adapter import SegmentKind, SegmentWorkflows
from sme_agent_framework.persistence.postgres import (
    APPROVALS_ROLE,
    EXECUTOR_ROLE,
    GATE_ROLE,
    RUNNER_ROLE,
    PostgresStore,
)
from sme_agent_framework.persistence.postgres_state import (
    PostgresThreadStateStore,
    PostgresWorkflowStateStore,
)
from sme_agent_framework.persistence.state import (
    InMemoryThreadStateStore,
    InMemoryWorkflowStateStore,
    ThreadStateStore,
    WorkflowStateStore,
)
from sme_agent_framework.runner.events import EventStore, InMemoryEventStore
from sme_agent_framework.runner.postgres_events import PostgresEventStore


@dataclass
class RuntimeStores:
    """The stores, one handle per component that uses them.

    In memory, the handles that share data are the same object. In Postgres, each is its own
    connection under the component's role, so a component can do only its own job.
    """

    gate: AuthorisationStore
    executor: AuthorisationStore
    approvals: AuthorisationStore
    ledger: ActionLedger
    events: EventStore  # the runner takes events
    approval_events: EventStore  # the approval service puts them
    intake_events: EventStore  # intake puts start events (P2-3; no role of its own yet)
    state: ThreadStateStore
    wf_state: WorkflowStateStore
    _opened: list[PostgresStore] = field(default_factory=list, repr=False)

    @classmethod
    def in_memory(cls) -> RuntimeStores:
        auth = InMemoryAuthorisationStore()
        events = InMemoryEventStore()
        return cls(
            gate=auth,
            executor=auth,
            approvals=auth,
            ledger=InMemoryActionLedger(),
            events=events,
            approval_events=events,
            intake_events=events,
            state=InMemoryThreadStateStore(),
            wf_state=InMemoryWorkflowStateStore(),
        )

    @classmethod
    def postgres(cls, conninfo: str, *, schema: str | None = None) -> RuntimeStores:
        """Postgres stores; nothing connects until first use."""
        opened: list[PostgresStore] = []

        def open_[S: PostgresStore](store_type: type[S], role: str | None) -> S:
            store = store_type(conninfo, schema=schema, role=role)
            opened.append(store)
            return store

        return cls(
            gate=open_(PostgresAuthorisationStore, GATE_ROLE),
            executor=open_(PostgresAuthorisationStore, EXECUTOR_ROLE),
            approvals=open_(PostgresAuthorisationStore, APPROVALS_ROLE),
            ledger=open_(PostgresActionLedger, EXECUTOR_ROLE),
            events=open_(PostgresEventStore, RUNNER_ROLE),
            approval_events=open_(PostgresEventStore, APPROVALS_ROLE),
            intake_events=open_(PostgresEventStore, None),
            state=open_(PostgresThreadStateStore, RUNNER_ROLE),
            wf_state=open_(PostgresWorkflowStateStore, RUNNER_ROLE),
            _opened=opened,
        )

    async def close(self) -> None:
        for store in self._opened:
            await store.close()


async def run_segment(segments: SegmentWorkflows, kind: SegmentKind, event_id: str) -> str:
    """Run the segment for ``event_id`` and return its run ID; safe to repeat after a crash.

    The workflow ID is the event ID. If DBOS already has that workflow (finished, or left PENDING
    by a dead worker and now being recovered by ``DBOS.launch()``), wait for it. Otherwise start
    it. Call after ``DBOS.launch()``, from a single worker per segment (multiple workers: C4).
    """
    try:
        handle: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(event_id)
    except error.DBOSNonExistentWorkflowError:
        return await segments.run(kind, event_id)
    result: str = await handle.get_result()
    return result
