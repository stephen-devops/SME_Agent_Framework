"""Durable operations: the seam between the runners and a durable-execution engine (Impl. Ch. 13,
13.1; T9).

The runners route every piece of their own I/O through ``Durable.step``: taking the event, loading
the matter's configuration and checkpoint, each gate decision, each executor call, and saving the
checkpoint. Outside a durable workflow a step simply runs (``INLINE``, D17, E15). Inside a DBOS
workflow (``persistence.dbos_adapter.DBOSDurable``) each step's result is recorded, and a workflow
recovered after a crash gets the recorded result back instead of running the step again.

What that means for safety (Impl. Ch. 13.1, 14):

* a recorded gate decision is re-used only by the same workflow at the same position, so for the
  same proposal; it is never a standing authority. The executor still checks the permit, the
  agent's status, the policy version and stale facts when it runs;
* an executor call that was interrupted runs again. The action ledger, not the recording, prevents
  a second effect: the executor finds the action already claimed and reconciles it with the vendor
  instead of dispatching again.

Model requests are recorded by Pydantic AI's ``DBOSDurability`` capability, not by this seam.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final, Protocol

# Step names, recorded by the durable engine. Keep them stable: a workflow recovered after an
# upgrade must find the same names at the same positions.
STEP_EVENT: Final = "sme.event"
STEP_CONFIG: Final = "sme.config"
STEP_LOAD: Final = "sme.load_checkpoint"
STEP_SAVE: Final = "sme.save_checkpoint"
STEP_GATE: Final = "sme.gate"
STEP_EXECUTE: Final = "sme.execute"


class Durable(Protocol):
    @property
    def run_id(self) -> str | None:
        """The durable run this code is part of, if any: the same ID again when the run is
        recovered after a crash. ``None`` outside a durable run, where nothing is ever re-run."""
        ...

    async def step[T](self, name: str, fn: Callable[[], Awaitable[T]]) -> T:
        """Run ``fn`` once and return its result; recorded under ``name`` when durable."""
        ...


class Inline:
    """No durable engine: every step just runs, and nothing is ever re-run."""

    @property
    def run_id(self) -> str | None:
        return None

    async def step[T](self, name: str, fn: Callable[[], Awaitable[T]]) -> T:
        return await fn()


INLINE: Final = Inline()
