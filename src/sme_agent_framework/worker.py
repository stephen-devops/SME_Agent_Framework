"""Worker process building blocks (Phase 2, P2-2; DBOS GO condition 1).

A worker is one OS process that runs segments as DBOS workflows over the Postgres stores. If it
dies (``kill -9``), nothing it held in memory matters: the next worker opens the same stores,
``DBOS.launch()`` recovers every segment left PENDING, and the action ledger makes sure an
interrupted send is reconciled with the vendor, never sent again (T10 Section 4.3).

This module holds the parts of that which do not depend on a particular application:

* ``RuntimeStores``: every store a worker needs, each component's store under its own database
  role (migration 0002), or all in memory for the harness (D17);
* ``run_segment``: restart-safe start of a segment. Running the same command again after a crash
  attaches to the workflow DBOS is recovering instead of starting a second one. A segment left
  unfinished under another application version or worker is refused (``SegmentElsewhere``),
  never waited on: this worker would never recover it;
* deploys (DBOS GO condition 5; ``deployment/runbook/drain.md``): ``drain`` waits for this
  worker's own unfinished segments to finish, and ``stranded`` lists unfinished segments of other
  application versions, which only a worker of that version can recover.

The process entry point that feeds a worker its events arrives with intake (P2-3). Until then the
kill tests drive a worker process directly (``tests/support/kill_worker.py``).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from dbos import DBOS, WorkflowHandleAsync, WorkflowStatus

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


# A segment not yet finished. DBOS 3.7 recovers a PENDING workflow by re-enqueueing it on an
# internal queue (ENQUEUED), from which a worker of the same application version takes it
# (PENDING again) and runs it.
UNFINISHED = ("PENDING", "ENQUEUED")


class SegmentElsewhere(RuntimeError):
    """The segment's workflow is unfinished under another application version or worker.

    DBOS recovers a workflow only in a worker of the same application version (and, for one left
    PENDING, the same ``executor_id``), so this worker must not wait for it: the event should be
    retried later, and if it was left by a crash, a worker of that version must recover it
    (drain; ``deployment/runbook/drain.md``)."""

    def __init__(self, event_id: str, app_version: str | None, executor_id: str | None):
        super().__init__(
            f"segment {event_id} is unfinished under version {app_version!r} on worker "
            f"{executor_id!r}; this worker runs {DBOS.application_version!r} on "
            f"{DBOS.executor_id!r}"
        )
        self.event_id = event_id
        self.app_version = app_version
        self.executor_id = executor_id

    def __reduce__(self) -> tuple[type[SegmentElsewhere], tuple[str, str | None, str | None]]:
        return type(self), (self.event_id, self.app_version, self.executor_id)


def _elsewhere(status: WorkflowStatus) -> bool:
    """Whether this worker can never run or recover the unfinished workflow ``status``."""
    if status.app_version != DBOS.application_version:
        return True  # only a worker of its own version dequeues or recovers it
    # PENDING on another worker: that worker is running it (or, if it died, recovers it).
    return status.status == "PENDING" and status.executor_id != DBOS.executor_id


async def run_segment(segments: SegmentWorkflows, kind: SegmentKind, event_id: str) -> str:
    """Run the segment for ``event_id`` and return its run ID; safe to repeat after a crash.

    The workflow ID is the event ID. If DBOS already has that workflow (finished, or left by this
    worker's previous process and now being recovered by ``DBOS.launch()``), wait for it. If it
    is unfinished under another version or worker, raise ``SegmentElsewhere``. Otherwise start
    it. Call after ``DBOS.launch()``.
    """
    status = await DBOS.get_workflow_status_async(event_id)
    if status is None:
        return await segments.run(kind, event_id)
    if status.status in UNFINISHED and _elsewhere(status):
        raise SegmentElsewhere(event_id, status.app_version, status.executor_id)
    handle: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(event_id)
    result: str = await handle.get_result()
    return result


async def unfinished_segments(*, app_version: str | None = None) -> list[WorkflowStatus]:
    """Segment workflows not yet finished (PENDING or ENQUEUED), optionally of one version."""
    return await DBOS.list_workflows_async(
        status=list(UNFINISHED),
        app_version=app_version,
        load_input=False,
        load_output=False,
    )


async def stranded() -> list[WorkflowStatus]:
    """Unfinished segments of any application version but this worker's. After a deploy, each
    needs a worker of its own version to recover it; until then its event cannot proceed."""
    return [s for s in await unfinished_segments() if s.app_version != DBOS.application_version]


async def drain(*, timeout: float, poll: float = 0.2) -> list[str]:
    """Wait until this worker has nothing left to finish: no segment of its version PENDING on
    this worker or ENQUEUED (which this worker would take). That includes those
    ``DBOS.launch()`` is recovering. Returns the IDs still unfinished when ``timeout`` (seconds)
    runs out; empty when drained. Start no new segments meanwhile (stop intake)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        mine = [
            s.workflow_id
            for s in await unfinished_segments(app_version=DBOS.application_version)
            if s.status == "ENQUEUED" or s.executor_id == DBOS.executor_id
        ]
        if not mine or loop.time() >= deadline:
            return mine
        await asyncio.sleep(poll)
