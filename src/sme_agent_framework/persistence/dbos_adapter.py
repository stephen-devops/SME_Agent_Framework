"""DBOS wiring for run segments (Impl. Ch. 13.1, 14; T9).

One DBOS workflow per run segment. A segment starts from one event, a ``StartEvent`` or an
``ApprovalEvent``, and its workflow ID is that event's ID, so the same event can never run two
segments: DBOS returns the existing workflow instead. A segment ends on ask; the owner's decision
is a new event and starts a new segment. No workflow waits for a person (Impl. Ch. 12, 13.1).

Inside the workflow:

* the agent's model requests are DBOS steps, recorded by Pydantic AI's ``DBOSDurability``
  capability (``durability()``), attached when the agent is built, before ``DBOS.launch()``;
* the runner's own I/O (event, configuration, checkpoint load and save, each gate decision, each
  executor call) is a DBOS step through ``DBOSDurable``.

After a crash, ``DBOS.launch()`` in the new process recovers every pending segment: recorded steps
return their recorded results and the first unrecorded step runs again. The action ledger, not
DBOS, makes that safe for connector calls (``runner.durable``).

Two stores, two jobs (Impl. Ch. 13): DBOS keeps the execution history within a segment; the
framework's checkpoint keeps the matter's state between segments. Neither replaces the other.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Literal, Protocol

from dbos import DBOS, DBOSConfig, SetWorkflowID, WorkflowHandleAsync
from pydantic_ai.durable_exec.dbos import DBOSDurability

SegmentKind = Literal["start", "resume"]


class DBOSDurable:
    """``Durable`` on DBOS: inside a workflow, each step is a recorded DBOS step."""

    @property
    def run_id(self) -> str | None:
        """The workflow ID (the event's ID), the same when DBOS recovers the workflow."""
        return DBOS.workflow_id

    async def step[T](self, name: str, fn: Callable[[], Awaitable[T]]) -> T:
        if DBOS.workflow_id is None or DBOS.step_id is not None:
            # Outside a workflow, or already inside a step (steps do not nest): just run it.
            return await fn()

        async def run() -> T:
            return await fn()

        result: T = await DBOS.run_step_async({"name": name}, run)
        return result


def durability() -> DBOSDurability[Any]:
    """The capability that records an agent's model requests as DBOS steps. Sequential tool
    execution keeps the recorded step order the same on replay (Impl. Ch. 13.1)."""
    return DBOSDurability(parallel_execution_mode="sequential")


def dbos_config(
    *,
    database_url: str,
    schema: str = "dbos",
    name: str = "sme-agent-framework",
    executor_id: str = "local",
    application_version: str | None = None,
) -> DBOSConfig:
    """DBOS on the framework's Postgres server, with its tables in their own schema."""
    config: DBOSConfig = {
        "name": name,
        "system_database_url": database_url,
        "dbos_system_schema": schema,
        "executor_id": executor_id,
        "log_level": "WARNING",
        "notification_listener_polling_interval_sec": 0.1,
    }
    if application_version is not None:
        config["application_version"] = application_version
    return config


class SegmentRunner(Protocol):
    """``PydanticRunner`` and ``FixedWorkflowRunner`` both qualify."""

    async def start(self, event_id: str) -> str: ...

    async def resume(self, approval_event_id: str) -> str: ...


class SegmentWorkflows:
    """Registers one DBOS workflow that runs a segment with ``runner``.

    Create it (and build the agents) before ``DBOS.launch()``, once per process. ``style`` names
    the workflow, so both styles can be served by one process.
    """

    def __init__(self, style: str, runner: SegmentRunner):
        self.name = f"sme.{style}.segment"
        self._runner = runner

        async def segment(kind: SegmentKind, event_id: str) -> str:
            if kind == "start":
                return await self._runner.start(event_id)
            return await self._runner.resume(event_id)

        self._workflow: Callable[[SegmentKind, str], Awaitable[str]] = DBOS.workflow(
            name=self.name
        )(segment)

    async def start(self, event_id: str) -> str:
        """Run the segment for a start event as a DBOS workflow; returns its run ID."""
        return await self.run("start", event_id)

    async def resume(self, approval_event_id: str) -> str:
        """Run the segment for an approval event as a DBOS workflow; returns its run ID."""
        return await self.run("resume", approval_event_id)

    async def run(self, kind: SegmentKind, event_id: str) -> str:
        with SetWorkflowID(event_id):
            return await self._workflow(kind, event_id)


async def segment_result(event_id: str) -> str:
    """Wait for a segment's workflow, for example one DBOS is recovering, and return its run ID."""
    handle: WorkflowHandleAsync[str] = await DBOS.retrieve_workflow_async(event_id)
    return await handle.get_result()


async def recorded_steps(event_id: str) -> list[str]:
    """The names of the steps DBOS recorded for a segment, in order."""
    steps = await DBOS.list_workflow_steps_async(event_id, load_output=False)
    return [str(step["function_name"]) for step in steps]
