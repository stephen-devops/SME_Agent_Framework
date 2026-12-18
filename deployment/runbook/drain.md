# Deploying while matters are in flight: application version and drain

DBOS GO condition 5 (T10 §4.3; `documents/requirements/phase2_req.md`, P2-2 C5).

## Why a drain is needed

How DBOS 3.7 behaves:
- DBOS records an **application version** on every workflow (a segment).
- On launch, a worker recovers only the PENDING workflows that match both its version and its
  `executor_id`.
- Recovery re-enqueues the workflow on an internal queue (status ENQUEUED). A worker of **the
  same version** then takes it and runs it.
- A worker of any other version never touches it. Moving a workflow to a new version
  automatically appears to need the DBOS enterprise licence (T10 §4.2).
- `fork_workflow` would move it, but under a **new workflow ID**. That breaks the rule
  "workflow ID = event ID", which is what stops one event from running two segments. So it is
  not used.

What this means for the framework:
- **Waiting for the owner is safe across a deploy, by design.** A segment ends when the gate
  asks. The owner's decision is a new event, which starts a new segment under whatever version
  is then running. No workflow stays open while a person decides (Impl. Ch. 12, 13.1).
- **A segment still running at the deploy must finish under its own version.** This covers a
  segment that is running normally, and one left PENDING by a worker that crashed. Until it
  finishes, its event cannot proceed.
- A newer worker given that event refuses it with `SegmentElsewhere` rather than waiting forever
  (`worker.run_segment`). Its sends are safe either way: the ledger never sends twice.

## The application version

- Every worker sets `SME_APPLICATION_VERSION`, normally to the **release tag**. Without it the
  worker does not start (`persistence.dbos_adapter.application_version()`).
  - Left to itself, DBOS would derive a version from a hash of the workflow code. Any code
    change would then silently strand segments left PENDING by a crash.
- Never reuse a version for different code.
- Each worker also has a stable, unique **worker ID**. It is both the DBOS `executor_id` and the
  ledger's lease holder (GO condition 4). Restart a crashed worker with the same ID.

## What a new version must still read

A new version picks up matters the old one left waiting for approval. So it must read what the
old version wrote:
- checkpoints (`checkpoint.data`);
- events;
- pending proposals, approvals and permits;
- ledger entries.

Rules for a release:
- **Add, don't change.**
  - New checkpoint fields get defaults.
  - Never rename or remove a field, or change its meaning, in the same release that stops
    writing it.
- **Schema migrations first, and compatible with the old version.** Apply them before the
  deploy, while old workers may still be draining. A migration that the old version cannot run
  against needs two releases.
- **Step names** (`runner/durable.py`) need only be stable within a version. A segment is always
  finished by its own version.

## Procedure

1. **Stop intake.** Stop handing new events to the workers. Events already stored stay untaken
   and safe. Until intake exists (P2-3), this means not starting new segments.
2. **Drain the old workers.** On each old worker, wait until it has no unfinished segments:
   `worker.drain(timeout=...)` returns `[]`. To check across all workers:

   ```sql
   SELECT workflow_uuid, status, application_version, executor_id
   FROM <dbos_schema>.workflow_status
   WHERE status IN ('PENDING', 'ENQUEUED')
   ORDER BY created_at;
   ```

   Every row must have finished, or have stopped at a safe point. A segment that ended on ask
   has already finished.
3. **Stop the old workers.** Apply any new migrations (`python -m
   sme_agent_framework.persistence.migrations`).
4. **Start the new version** with its new `SME_APPLICATION_VERSION`.
5. **Check for stranded segments.** `worker.stranded()` lists unfinished segments of other
   versions; the SQL above shows the same. These are segments whose worker died during the
   drain, or that you didn't wait for. For each one:
   - start a worker of **that** version, with **the same worker ID** as the one that left it
     (DBOS recovers a PENDING workflow only for its own `executor_id`);
   - let it drain (`worker.drain()`), then stop it.

   The segment finishes as it would have: a send already made is confirmed with the vendor,
   never repeated.
6. **Resume intake.** An event redelivered for a segment that has already finished is harmless:
   the worker returns the finished result and runs nothing.

To roll back, follow the same procedure in the other direction.

## Tested

`tests/recovery/test_kill_recovery.py` (marker `kill`), with real worker processes on
Postgres, in both styles. Run on 2026-12-18:
- `test_an_approval_wait_spans_a_deploy`:
  - a v1 worker starts the matter, which stops for the owner's approval;
  - v1's drain finds nothing unfinished and nothing stranded;
  - after the owner approves, a v2 worker runs the approval's segment from the checkpoint v1
    wrote;
  - result: the matter completes with one send. The workflows are recorded as v1 and v2. The
    audit trail matches a run without a deploy.
- `test_a_segment_stranded_by_a_crash_is_drained_by_its_own_version`:
  - a v1 worker is killed during the approved send, after the vendor sent it;
  - given the event, v2 refuses it at once (`SegmentElsewhere`, exit status 3) and resends
    nothing;
  - v2's drain reports the segment stranded under v1;
  - a v1 worker's drain recovers it: the send is confirmed with the vendor and the matter
    completes;
  - given the event again, v2 returns the finished segment and runs nothing;
  - result: one send, and one reconciled outcome in the audit log.
- Checks that the tests can fail:
  - when the drain counted only PENDING segments, the test failed: the recovered segment was
    still ENQUEUED when the drain returned;
  - without the `SegmentElsewhere` check, the v2 worker waited for ever on the v1 segment (the
    test's 120 s timeout).
