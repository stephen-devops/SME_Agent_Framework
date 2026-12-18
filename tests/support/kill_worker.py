"""A real worker process for the kill -9 tests (DBOS GO condition 1; T10 Section 4.3).

Runs one segment of the E4 matter as a DBOS workflow, on the Postgres stores, the Postgres audit
log and the durable fake Gmail (``support.vendor``): everything that must survive a crash lives in
the database, nothing in this process. The test runs it as a subprocess::

    PYTHONPATH=tests python -m support.kill_worker --style agent_loop \\
        --schema S --dbos-schema D start evt-thread-1 [--crash-at after_send]

With ``--crash-at``, the worker freezes at that point and prints ``SME-CRASH-POINT <point>``;
the test then kills it with SIGKILL. Running the same command again without ``--crash-at`` is the
restart: ``DBOS.launch()`` recovers the segment the dead worker left PENDING, and ``run_segment``
waits for it instead of starting another. On success the worker prints ``SME-SEGMENT-DONE``.

``reconcile <action_id>`` asks the vendor about an UNKNOWN action from a fresh worker and prints
``SME-RECONCILED <state> <holder>`` (the vendor's search may have been down when the segment
recovered).

Deploys (DBOS GO condition 5): ``--app-version`` is the release the worker runs (default
``test-v1``). A segment left PENDING under another version is refused, not waited on: the worker
prints ``SME-SEGMENT-ELSEWHERE <version>`` and exits with status 3. ``drain -`` launches DBOS, which
recovers this version's PENDING segments, waits for them to finish and prints ``SME-DRAINED
<still pending>`` and ``SME-STRANDED <segments of other versions>``.

Several workers (DBOS GO condition 4): ``--worker-id`` names the worker (its lease holder and DBOS
``executor_id``; default ``local``), ``--clock-offset-minutes`` moves its clock on (to let a lease
expire), and ``--race N`` holds its ``take_over`` until N workers have reached theirs (a barrier
in the ``race_barrier`` table, which the test creates), so they race on the same fencing token. It
then prints ``SME-TAKE-OVER won`` or ``SME-TAKE-OVER lost``.

Reads ``SME_DATABASE_URL`` from the environment (or the repository's ``.env``).
"""

from __future__ import annotations

import argparse
import asyncio
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, NoReturn, get_args

import psycopg
from psycopg import sql

from sme_agent_framework.audit.postgres import PostgresAuditSink
from sme_agent_framework.connectors.catalogue import phase1_registry
from sme_agent_framework.env import load_local_env
from sme_agent_framework.execution.idempotency import LedgerConflict
from sme_agent_framework.worker import SegmentElsewhere, drain, run_segment, stranded
from support.durable import (
    AUDIT_WRITER,
    CrashPlan,
    CrashPoint,
    DurableStack,
    Style,
    first_contact_world,
    model,
)

READY = "SME-WORKER-READY"
CRASH = "SME-CRASH-POINT"
DONE = "SME-SEGMENT-DONE"
RECONCILED = "SME-RECONCILED"
TAKE_OVER = "SME-TAKE-OVER"
ELSEWHERE = "SME-SEGMENT-ELSEWHERE"
ELSEWHERE_EXIT = 3
DRAINED = "SME-DRAINED"
STRANDED = "SME-STRANDED"
DRAIN_TIMEOUT = 60.0  # seconds
RACE_TIMEOUT = 30.0  # seconds to wait for the other racers


@dataclass
class KillPlan(CrashPlan):
    """Freezes at the crash point and says so; the test sends SIGKILL."""

    async def crash(self) -> NoReturn:
        self.fired = True
        print(f"{CRASH} {self.point}", flush=True)
        await asyncio.Event().wait()  # killed here
        raise AssertionError("unreachable: the worker is killed at the crash point")


class RacingLedger:
    """The worker's ledger, holding ``take_over`` until ``n`` workers have reached theirs."""

    def __init__(self, inner: Any, dsn: str, schema: str, worker_id: str, n: int):
        self.inner = inner
        self._dsn, self._schema, self._worker_id, self._n = dsn, schema, worker_id, n

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def take_over(self, action_id: str, **kwargs: Any) -> Any:
        await self._barrier()
        try:
            entry = await self.inner.take_over(action_id, **kwargs)
        except LedgerConflict:
            print(f"{TAKE_OVER} lost", flush=True)
            raise
        print(f"{TAKE_OVER} won", flush=True)
        return entry

    async def _barrier(self) -> None:
        table = sql.Identifier(self._schema, "race_barrier")
        async with await psycopg.AsyncConnection.connect(self._dsn, autocommit=True) as conn:
            await conn.execute(
                sql.SQL("INSERT INTO {} (worker) VALUES (%s)").format(table), (self._worker_id,)
            )
            async with asyncio.timeout(RACE_TIMEOUT):
                while True:
                    cur = await conn.execute(sql.SQL("SELECT count(*) FROM {}").format(table))
                    row = await cur.fetchone()
                    if row is not None and row[0] >= self._n:
                        return
                    await asyncio.sleep(0.05)


def parse(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--style", choices=get_args(Style), required=True)
    parser.add_argument("--schema", required=True, help="schema with the framework's tables")
    parser.add_argument("--dbos-schema", required=True, help="schema for DBOS's tables")
    parser.add_argument("--crash-at", choices=get_args(CrashPoint))
    parser.add_argument("--vendor-cannot-look", action="store_true")
    parser.add_argument("--worker-id", default="local")
    parser.add_argument("--app-version", default="test-v1")
    parser.add_argument("--clock-offset-minutes", type=int, default=0)
    parser.add_argument("--race", type=int, default=0, help="racers to wait for at take_over")
    parser.add_argument("kind", choices=["start", "resume", "reconcile", "drain"])
    parser.add_argument("event_id", help="the event to run, or the action to reconcile")
    return parser.parse_args(argv)


async def main(args: argparse.Namespace) -> None:
    dsn = os.environ["SME_DATABASE_URL"]
    audit = PostgresAuditSink(dsn, schema=args.schema, role=AUDIT_WRITER)
    stack = DurableStack(
        registry=phase1_registry(),
        style=args.style,
        database_url=dsn,
        audit_schema=args.schema,
        dbos_schema=args.dbos_schema,
        audit=audit,
        world_data=first_contact_world(),
        can_look=not args.vendor_cannot_look,
        stores="postgres",
        durable_vendor=True,
        worker_id=args.worker_id,
        application_version=args.app_version,
        clock_offset=timedelta(minutes=args.clock_offset_minutes),
    )
    if args.race:
        stack.ledger = RacingLedger(stack.ledger, dsn, args.schema, args.worker_id, args.race)  # type: ignore[assignment]
    plan: KillPlan | None = None
    if args.crash_at:
        plan = KillPlan(args.crash_at)
        plan.arm()
    print(f"{READY} pid={os.getpid()}", flush=True)
    process = stack.boot(model(args.style), plan)  # DBOS.launch(): recovers PENDING segments
    exit_code = 0
    try:
        if args.kind == "drain":
            still = await drain(timeout=DRAIN_TIMEOUT)
            print(f"{DRAINED} {','.join(still) or '-'}", flush=True)
            others = [f"{w.workflow_id}@{w.app_version}" for w in await stranded()]
            print(f"{STRANDED} {','.join(others) or '-'}", flush=True)
        elif args.kind == "reconcile":
            entry = await process.executor.reconcile(args.event_id)
            print(f"{RECONCILED} {entry.state} {entry.claimed_by}", flush=True)
        else:
            try:
                run_id = await run_segment(process.segments, args.kind, args.event_id)
            except SegmentElsewhere as exc:
                print(f"{ELSEWHERE} {exc.app_version}", flush=True)
                exit_code = ELSEWHERE_EXIT
            else:
                print(f"{DONE} {run_id}", flush=True)
    finally:
        stack.shutdown()
        await stack.close()
        await audit.close()
    if exit_code:
        raise SystemExit(exit_code)


if __name__ == "__main__":
    os.environ.setdefault("PYDANTIC_AI_NO_BANNER", "1")
    load_local_env()
    asyncio.run(main(parse()))
