# SME Agent Framework: Phase 2 Requirements and Work Plan

**Phase 2: minimum viable framework.** Branch `phase2ViableFramework`.
Prepared 16 December 2026 from the Phase 1 outcome.

This document lists what is needed to start and finish Phase 2:
- the decisions and inputs required first;
- the work, as numbered tasks, each with its source, inputs, implementation details,
  dependencies, deliverables and acceptance tests;
- the exit tests;
- the updates needed to documents, code, configuration and the dependency set.

Tick the boxes as work completes.

---

## 0. Sources, precedence and section numbering

| Abbrev. | Document | Used for |
|---|---|---|
| **Design** | `../SME_Design_v3_1.pdf` | Requirements and build plan (§6.6) |
| **Note** | `../SME_Phase1_Reconciliation_Note.pdf` | Decisions D1–D17, configuration schema, Phase 1 tasks, items moved to Phase 2 (§6) |
| **Impl.** | `../SME_Pydantic_Implementation_v2.pdf` | How to build it with Pydantic AI and DBOS (Ch. 4–23) |
| **T10** | `../findings/SME_Phase1_Findings_T10.md` | Phase 1 results, library differences, DBOS GO conditions, revised estimate |

**Precedence** (Note §1): Design v3.1 governs requirements. The Note beats Impl. where they
differ. Where Impl. differs from what the pinned libraries actually do, T10 §4 records what
Phase 1 found and did. T10's findings take priority until Impl. is revised (task P2-0.5).

**Section numbering.** Design **§6.6.2** is *Phase 1, technical proof of concept*. It is the
baseline Phase 2 builds on, and it lists the items deferred into Phase 2: duplicate-event and
concurrent-run tests, and executor isolation. Design **§6.6.3** is *Phase 2, minimum viable
framework* and defines the Phase 2 scope. This document covers both: §6.6.2 carry-overs and
§6.6.3 scope.

---

## 1. Starting point: what Phase 1 delivered

**Phase 1 answer: yes.** Pydantic AI 2.79.0 and DBOS 3.7.0 carry the control path for both
workflow styles, and no way round the gate was found. All 15 exit tests (E1–E15) pass. The
suite has 478 tests: 429 need no database, 48 need PostgreSQL and 1 needs a real model.

**DBOS: conditional GO** (T10 §4.3). Five conditions must be met early in Phase 2 (task P2-2).

### 1.1 What exists and can be reused

| Area | Code | State |
|---|---|---|
| Contracts | `core/models.py` (`ProposedAction`, `GateDecision`, `ToolResult`, `AuditEntry`, `InvoiceFacts`) | Done |
| Configuration | `core/configuration.py`; three YAML files under `applications/credit_control/config/` | Done; start-up validation per Note §3 |
| Interfaces | `core/interfaces.py`: `Connector`, `Gate`, `ToolExecutor`, `Runner`, `Reconcilable`, `FactsProvider`, `AuditSink` | `ApprovalChannel` and `EventSource` still missing (marked "Phase 2") |
| Registry and fakes | `connectors/catalogue.py`, `connectors/fakes/*` | Done; real adapters are Phase 3 |
| Gate | `gate/engine.py`, `gate/rules/builtin.py` (external_message, transaction_value, working_hours, rate_limit) | Done; per-matter totals rule missing (D13) |
| Authorisation store | `gate/authorisation.py` (`InMemoryAuthorisationStore`: permits, pending proposals, approvals, turn slots) | **In memory only** |
| Executor | `execution/executor.py`, `execution/idempotency.py` (`InMemoryActionLedger`), `execution/rechecks.py` | Works; **in-process**, **in-memory ledger**, orphan detection uses an in-process `_in_flight` set |
| Compensation | `execution/compensation.py` | Stub |
| Audit | `audit/chain.py`, `audit/postgres.py`, migration `0001_audit_log.sql` (writer and reader roles, triggers) | Done in PostgreSQL; **no anchor** |
| Activity view | `audit/activity.py` | Stub |
| Approvals | `approvals/service.py` (`ApprovalService.decide`) | Logic exists; **no channel, sign-in, links, chain or timers** (`approvals/channels.py` is a stub) |
| Runner | `runner/pydantic_runner.py`, `runner/governance.py`, `runner/workflow.py`, `runner/tools.py`, `runner/deps.py` (`ModelPrice`) | Done for both styles |
| Durability seam | `runner/durable.py`, `persistence/dbos_adapter.py` (already accepts `application_version`) | Done; hardening needed |
| Checkpoints | `persistence/state.py` (`InMemoryThreadStateStore`, `InMemoryWorkflowStateStore`, revision CAS) | **In memory only** |
| Events | `runner/events.py` (`InMemoryEventStore`) | **In memory only**; no HTTP intake |
| Intake | `intake/service.py`, `intake/queue.py` | Stubs |
| Evaluation | `evaluation/scenarios.py`, `runner.py`, `checks.py`; `tests/support/harness.py` | Stubs in `src`; a working harness exists in `tests/support` |
| Migrations | `persistence/migrations.py` (minimal ordered SQL runner) | Works; may need a proper tool as the schema grows |
| Database | PostgreSQL 18.7 on an adjacent machine (not deployed from this repository); `deployment/runbook/pg_auth_check.py` | Running; reached through `SME_DATABASE_URL` in the local `.env` |
| Deployment | No application containers yet | To build (P2-4, P2-8) |

### 1.2 Known gaps and housekeeping found while preparing this document

- The Postgres server on the adjacent machine is reached on a LAN address with no TLS and a
  superuser login (T10 §7).
- `docs/evidence/` (exit-test spreadsheet, JUnit XML, report script) is gitignored. It needs a
  decision: commit it, or archive it for the handover pack.
- `credit_control.yaml` still says `style: agent_loop`, but T10 §5 recommends `fixed_workflow`
  (decision Q1).

---

## 2. Phase 2 goal, scope and exit criterion

**Goal (Design §6.6.1, §6.6.3).** Build the first application's shared infrastructure: intake,
runner, gate, executor, approval, audit, state, configuration and tests.

**Exit criterion (Design §6.6.1).** *One end-to-end event can be processed, deferred, resumed
and audited in an isolated test deployment.*

In concrete terms, this is Impl. Ch. 21's "definition of done" run against fakes:
1. A signed email event arrives at the intake endpoint.
2. The runner looks up the invoice and proposes a reminder.
3. The gate asks, and the run ends.
4. The worker process is killed (`kill -9`) and restarted.
5. The owner signs in, opens the link and approves.
6. The run resumes, and exactly one reminder is sent (or the outcome is UNKNOWN and is reconciled).
7. The audit log rebuilds the whole matter, and the activity view tells pending items from sent ones.
8. A direct executor call from the runner container is refused.

All of this happens in containers, with the executor isolated (P2-4).

**Scope rule (Design §6.6.3).** Build only what the first application (credit control) needs.
Do not reimplement generic agent loops, tool schemas, guardrails, evaluation libraries or
durable-execution engines. Defer:
- multiple approval channels;
- broad connector coverage;
- general policy engines;
- advanced dashboards;
- cross-client infrastructure;
- graph orchestration;
- emerging governance protocols.

**Effort.** **15–20 developer days** (T10 §6), against the Design's 10–15. The breakdown is in
Section 6.

---

## 3. Decisions and inputs required before or early in Phase 2

These are the Note §6 "to confirm before Phase 2 starts" items plus what T10 added. A task that
depends on a decision cannot finish until it is made.

| # | Decision / input | Options | Owner | Blocks | Phase 1 input |
|---|---|---|---|---|---|
| Q1 | **Which style credit control uses** | fixed workflow / agent loop | Brian | P2-9 scenarios, Phase 3; `credit_control.yaml` `style:` | T10 §5 recommends **fixed workflow**: 1 LLM call against 4, template text, trusted recipients |
| Q2 | **How the approver signs in** | one-time code by email / client's Microsoft or Google sign-in (OIDC) | Owner + developer | P2-5 | None; Impl. requires an authenticated reviewer but names no method |
| Q3 | **Where `FactsProvider` reads from live** | read-only connector credential held by the gate / facts fetched by the executor and passed to the gate | Developer (architecture) | P2-4 network rules, P2-1 schema | Phase 1 used a fake provider, checked again at dispatch |
| Q4 | **Model and region for the first deployment** | Anthropic / OpenAI / Azure OpenAI in an EU region (Design §6.5) | Owner + developer | `ModelPrice` table, `model.name` pin, P2-0.1 real-model run | The price table is versioned, so the pin fixes only that table |
| Q5 | **DBOS keep or fall back** | keep DBOS / framework-only Postgres checkpoints | Developer | P2-2 onwards | Conditional GO. Fall back if conditions 1–3 are not met within about 2 days (T10 §4.3) |
| Q6 | **Where the daily audit anchor goes** | locked storage bucket (object lock) / daily email to the owner | Owner + developer | P2-6 | Design §2.8 allows either |
| Q7 | **Target for the "isolated test deployment"** | local containers on a private network (using the adjacent Postgres server) / a cloud account | Developer | P2-4, P2-8 | Impl. Ch. 20 suggests local multi-container hosting for the pilot |
| Q8 | **Migration tool** | keep `persistence/migrations.py` / adopt Alembic or similar | Developer | P2-1 | The minimal runner is enough for Phase 1 |
| Q9 | **Evidence files** | commit `docs/evidence` / archive it outside the repo | Developer | Handover pack | Gitignored today (T10 §7) |
| Q10 | **First SME / host and funding** (Design §6.5, §6.1) | — | TUS | Phase 3 only; not a Phase 2 blocker | — |

- [ ] Q1 decided and recorded
- [ ] Q2 decided and recorded
- [ ] Q3 decided and recorded
- [ ] Q4 decided and recorded (model ID pinned, price table version set)
- [ ] Q5 decided at the P2-2 checkpoint
- [ ] Q6 decided and recorded
- [ ] Q7 decided and recorded
- [ ] Q8 decided and recorded
- [ ] Q9 decided and recorded

Record each decision in a short decisions log, continuing the Note's numbering (D18 onward).
Section 8 proposes where.

---

## 4. Phase 2 tasks

Each task gives:
- **Source**: the requirements it implements;
- **Inputs**: what must exist first;
- **Implementation**: operational and technical details;
- **Deliverables**;
- **Acceptance**: the tests that prove it;
- **Depends on**;
- **Estimate**, in developer days.

### P2-0. Pre-start housekeeping (about 0.5–1 day, partly outside the estimate)

**Source:** T10 §5, §7; Note §1; Design §6.6.7.

- [ ] **P2-0.1 Real-model behaviour run** (T10 §5, "the first task in Phase 2").
  - Run `pytest -m real_model` (`tests/scenarios/test_credit_control_real_model.py`) with
    `SME_REAL_MODEL` and the provider key from `.env`.
  - Record the tokens, cost and pass rate over repeated runs (Design §5.4, §5.5). Use these to
    confirm Q1 and calibrate `max_llm_spend_eur`.
  - *Needs:* Q4 (at least a provisional model) and an API key.
- [ ] **P2-0.2 Development infrastructure hygiene** (T10 §7).
  - Add `.env.example` with placeholder values only.
  - On the adjacent Postgres server, enable TLS, restrict which hosts can connect (firewall and
    `pg_hba.conf`), and replace the superuser login with per-component roles. P2-1 and P2-8
    complete this.
- [x] **P2-0.3 Record the Postgres server's details** in `docs/ADOPTION.md`: the server is
  recorded as running on the adjacent machine and managed outside this repository (done
  16 Dec 2026). Still to do: confirm the running version with `SELECT version();` and correct
  the recorded 18.7 if it differs.
- [ ] **P2-0.4 Decide on the evidence files (Q9)** and fix the empty bullet in T10 §6.
- [ ] **P2-0.5 Revise the implementation document once** (Note §1).
  - Fold T10 §4.1–4.2 into Impl.: tool argument models taken as a single `args` parameter,
    `ApprovalRequired(metadata)`, flat `override_args`, graceful limits through
    `before_model_request` and `SkipModelRequest`, deep-copied usage, gate and executor recorded
    as explicit DBOS steps, pickle constraints, and so on.
  - Remove the superseded Ch. 22 roadmap (D1).
  - Apply D5 (dotted names) and D6/D7 (configuration layout and limit names) to Impl. Ch. 5.
  - This can run alongside other work. It is documentation, not a code blocker.

---

### P2-1. PostgreSQL stores (3–4 days)

**Source:** Design §2.9, §6.6.3 "State and checkpoints"; Impl. Ch. 4.1, 8, 13, 14; T10 §4.3
condition 1, §6. Needed whether or not DBOS is kept.

**Inputs:** the in-memory store interfaces in `gate/authorisation.py`,
`execution/idempotency.py`, `persistence/state.py` and `runner/events.py`; the migration runner;
a Postgres 18.7 test database (the testcontainers fixtures in `tests/conftest.py`). Q3 may add a
facts-cache table. Q8 decides the tooling.

**Implementation:**
- Write a Postgres implementation for each in-memory store, behind the same async interface, so
  the runners stay unchanged (E15 must still pass in memory).
  - **Action ledger** (`action_ledger`).
    - States PENDING → CLAIMED → SUCCEEDED / FAILED / UNKNOWN → COMPENSATED (Impl. Ch. 14).
    - `action_id` is unique. Transitions are compare-and-swap on (state, token).
    - **Fencing token** from a sequence. `take_over` increments it.
    - Columns: `audited` flag, argument digest, permit ID, result JSON, external reference.
    - Replace the in-process `_in_flight` set with lease-based ownership: a `claimed_by` worker
      ID, a `lease_expires_at` and a token. A claim whose lease has expired is orphaned and must
      be reconciled, never dispatched again (T10 §4.3 condition 4).
  - **Authorisation store.**
    - `permit`: action digest, client, actor, tool, policy version, expiry, approval reference,
      consumed.
    - `pending_proposal`: an immutable copy of the exact validated arguments shown to the
      reviewer.
    - `approval_record`: original and edited digests, reviewer identity, decision, expiry,
      nonce, consumed.
    - `turn_slot`: one change-making call per (run_id, turn) (D9).
    - Consume each permit, approval and nonce atomically with `UPDATE … WHERE consumed = false
      RETURNING`.
  - **Checkpoints** (`thread_checkpoint`, `workflow_checkpoint`).
    - Columns: thread ID, run or segment ID, **revision with CAS**, status, serialised messages
      (`ModelMessagesTypeAdapter`), pending calls with action IDs and approval IDs, cumulative
      budgets (LLM calls, tool calls, estimated spend), configuration, model, prompt and policy
      versions, event cursor, lease and fencing metadata (Impl. Ch. 13 table).
    - Save at four points: before the first model call, after durable boundaries, when ending
      for approval, and at completion.
    - Run a scheduled clean-up that keeps only the final checkpoint of a closed thread
      (Design §2.9).
  - **Event store / inbox.** `UNIQUE (client, source, external_id)`. Payload by reference.
    Status. Shared with P2-3.
- Add separate DB roles per component (Impl. Ch. 20):
  - **state**: runner;
  - **authorisation**: gate and approval service;
  - **ledger**: executor;
  - **audit writer** and **audit reader**: these exist already.
  - No component uses the superuser at runtime.
- Never hold a database transaction open across external I/O (Impl. Ch. 8).
- Store money as `numeric` mapped to `Decimal`, never floats (Note §3).
- Add migrations `0002_…` onward, one per store.

**Deliverables:**
- Postgres store classes, for example `persistence/postgres_state.py`,
  `gate/authorisation_pg.py` and `execution/ledger_pg.py`;
- migrations;
- the role grants;
- a store selector in the composition root (in memory for tests and the harness, Postgres for
  deployment).

**Acceptance:**
- [x] Each store passes the same contract tests as its in-memory twin, parametrised over both
      backends (`tests/integration/test_runtime_stores.py`).
- [x] Concurrent CAS conflicts raise `RevisionConflict` / `LedgerConflict`, and no lost update
      occurs under parallel writers.
- [x] A permit or approval can be consumed once only under concurrency. (Nonces arrive with P2-5.)
- [x] Per-component roles cannot touch other components' tables (negative grant tests).
- [x] The full suite still passes on in-memory stores. The E13 crash-recovery matrix also passes
      on the Postgres stores, each component under its own role
      (`tests/recovery/test_dbos_recovery.py`, `[postgres-…]` cases).

**Status (17 Dec 2026): stores done.**
- Code: `persistence/postgres.py` (shared connection, `StoreUnavailable`),
  `execution/postgres_ledger.py`, `gate/postgres_authorisation.py`,
  `persistence/postgres_state.py`, `runner/postgres_events.py`; migration
  `0002_runtime_stores.sql`.
- Callers (gate, executor, rules, approval service, runners) are typed against the store
  Protocols (`ActionLedger`, `AuthorisationStore`, `CheckpointStore`, `EventStore`), not the
  in-memory classes.
- Still open, and moved to where they are needed:
  - ledger leases (`claimed_by`, `lease_expires_at`) → P2-2 C4;
  - store selection in a composition root → the worker entry point in P2-2 C1;
  - the scheduled clean-up of closed threads' checkpoints → P2-8;
  - a role for intake to put start events → P2-3.

**Depends on:** P2-0.2 (roles and credentials), Q8. **Unblocks:** P2-2, P2-3, P2-4, P2-5.

---

### P2-2. DBOS hardening: the five GO conditions (2–3 days)

**Source:** T10 §4.2, §4.3 (conditions 1–5); Design §6.6.2 (recovery requirements), §6.6.3;
Impl. Ch. 13.1, 14.

**Inputs:** P2-1 Postgres stores; `runner/durable.py`; `persistence/dbos_adapter.py`;
`tests/recovery/test_dbos_recovery.py`; `tests/support/durable.py`.

**Implementation:**
- [x] **C1 Real process kill.** *Met 17 Dec 2026; details below.*
  - Run the worker as a separate OS process using the Postgres stores.
  - Repeat the whole E13 matrix with `kill -9` on the worker:
    - before the model call;
    - after the gate decision;
    - after the fake send;
    - before the ledger commit;
    - inside the gate step.
  - Restart the worker and let `DBOS.launch()` recover the workflow.
  - The fake connector must keep its state outside the killed process, for example in a fake
    vendor service or a Postgres-backed fake world. Otherwise "effects" vanish with the process.
  - **Result.** `tests/recovery/test_kill_recovery.py` (marker `kill`), 17 tests, all passing:
    - each segment runs in its own worker process (`tests/support/kill_worker.py`) on the
      Postgres stores, each component under its own role. The fake Gmail records its sent mail in
      Postgres (`tests/support/vendor.py`);
    - the worker freezes at the crash point and the test sends SIGKILL (exit code −9 asserted).
      The same command then runs in a fresh worker, and `run_segment` (`worker.py`) attaches to
      the workflow `DBOS.launch()` is recovering;
    - all 11 E13 cases (both styles, four crash points, both segments): one confirmed send at
      the vendor, a SUCCEEDED ledger entry, both workflows SUCCESS, and an audit trail identical
      to a run without a crash. A kill between the send and the ledger commit is settled by
      asking the vendor;
    - a kill inside the gate step: nothing sent, and (before C2) the owner was asked again; C2
      replaced this test with the three gate cases below;
    - a kill after the send with the vendor's search down: UNKNOWN, nothing resent; a later
      `reconcile` from a fresh worker confirms the one send.
  - **Check that the tests can fail.** With each new worker given an empty in-memory ledger
    (forgetting the dead worker's claim), the kill cases fail. No second send happened even
    then: the Postgres permit is single-use, so the retry was refused. That is a second,
    independent layer of protection.
- [x] **C2 Idempotent gate per (action_id, digest).**
  - If the gate has already issued a permit for an approval, return that permit instead of
    judging again and asking the owner a second time.
  - Make "spend the approval" and "issue the permit" one transaction, keyed by
    (action_id, digest).
  - **Result.** Not one database transaction: the audit entry sits between spending the approval
    and saving the permit, and the audit log is a separate store under its own role. Instead the
    steps are linked so that a crash between any two of them can be finished later:
    - the approval records the `permit_id` it was spent for (`approval_record.permit_id`, added
      by migration `0003_approval_grant.sql`, with the gate's `UPDATE (consumed, permit_id)`
      grant);
    - before spending an approval, the gate calls `find_grant(action_id, digest)`. If the
      permit exists and has not expired, it is returned as is, with no new audit entry. If the
      approval was spent but the permit never saved, the same permit ID is issued again and the
      decision audited with `"recovered": true`;
    - the permit is saved only after its decision is audited, and `save_permit` keeps the first
      copy (`ON CONFLICT DO NOTHING`);
    - a grant never overrides a deny, covers only its own digest, and lapses with the permit
      (or, if the permit was never saved, with the approval). After that the owner is asked
      again.
  - Tests: gate unit tests (`tests/unit/test_gate.py`), grant contract tests on both backends
    (`tests/integration/test_runtime_stores.py`), and three gate crash points × both styles:
    in process on both backends (`test_crash_inside_the_gate_does_not_ask_the_owner_again`, 12
    cases) and with a real SIGKILL (`test_kill_inside_the_gate_does_not_ask_the_owner_again`, 6
    cases):

    | Crash point | Decisions for the send | Result |
    |---|---|---|
    | `inside_gate_step` (permit saved, step not recorded) | ask, allow | same permit returned |
    | `after_approval_spent` (before the audit entry) | ask, allow (recovered) | re-issued once |
    | `before_permit_saved` (after the audit entry) | ask, allow, allow (recovered) | same permit ID |

    Every case: completed with one approval, one send at the vendor, ledger SUCCEEDED, audit
    chain verifies.
  - **Check that the tests can fail.** With the grant lookup removed from the gate, all 18 crash
    cases fail.
- [x] **C3 Idempotent event read and checkpoint save per run ID.**
  - Re-taking an already-taken event for the same run returns it instead of raising
    `EventAlreadyProcessed`.
  - Re-saving the same checkpoint revision for the same run is a no-op.
  - Covers the two unexercised windows in T10 §4.3.
  - **Result.** Both windows were first shown to fail as T10 predicted: a recovered segment
    stopped with `EventAlreadyProcessed`, or with `RevisionConflict`. Then:
    - the durable seam reports the run it is part of: `Durable.run_id` is the DBOS workflow ID
      (the event's ID, the same after recovery), and `None` inline, where nothing is re-run;
    - `take_start` / `take_approval(event_id, *, run_id)` record the taker (`event.taken_by`,
      migration `0004_retake_by_run.sql`, with the runner's `UPDATE (taken_at, taken_by)`
      grant). The same run gets the event back; another run, or a take outside a durable run,
      is still refused, so a replayed approval still does nothing (E6);
    - `save(checkpoint, *, expected_revision, run_id)`: on a conflict, if the stored checkpoint
      is the next revision and was saved by the same run, it is returned. Any later revision, or
      another run's save, is still a conflict. No migration was needed: the run ID is already in
      the checkpoint;
    - both runners pass the run ID to every event take and checkpoint save.
  - Tests: contract tests on both backends, and two new crash points (`inside_event_step`,
    `inside_save_step`: the store has done the work, DBOS has not recorded the step) added to
    the E13 matrix in both segments and both styles. That is 16 in-process cases (memory and
    Postgres) and 8 real-kill cases. Each ends exactly like a run without a crash: completed,
    one send, ledger SUCCEEDED, both workflows SUCCESS, the no-crash audit trail.
  - **Check that the tests can fail.** With the DBOS seam reporting no run ID, all 8 real-kill
    cases fail.
  - **Known limit.** A run's save is recognised only while it is the latest. If a run were
    recovered only after the next segment had saved over its checkpoint, the recovered run would
    still end with `RevisionConflict`. The matter is unaffected (the next segment already built
    on that save), but the old workflow would show ERROR. This needs the owner's approval and the
    next segment to finish between the crash and the recovery; C4 (leases) and C5 (drain) bear
    on it.
- [x] **C4 Multiple workers.** Use ledger leases with fencing tokens from P2-1. Test two worker
      processes racing on the same orphaned claim: exactly one reconciles.
  - **Result.**
    - Every ledger claim is held under a `Lease` (`claimed_by`, `lease_expires_at`, migration
      `0005_ledger_leases.sql`). The holder is the worker ID, which is also the worker's DBOS
      `executor_id` (DBOS recovers only its own `executor_id`'s workflows on launch).
    - `take_over` is one conditional UPDATE: the current fencing token, and the lease is the
      caller's own, has expired, or is absent. It draws a new token and records the new lease.
      Of several workers racing on the same token, exactly one wins.
    - The executor (`worker_id`, `lease`, default 5 minutes) treats a claim as orphaned when
      it is not running in this process and either this worker holds it (its previous process
      died, so recovery is immediate, as in the E13 matrix) or the lease has expired. While
      another worker's lease is live, it backs off: `execute` reports `in_progress`, `reconcile`
      leaves the entry alone, and the vendor is not asked.
    - A worker that loses the race backs off and reports what the ledger holds. A worker fenced
      out while dispatching (its lease expired, another took over) writes nothing and reports
      the recorded outcome.
    - The in-process `_in_flight` set stays, alongside the lease, for concurrent calls within
      one process.
  - Tests:
    - ledger contract on both backends: the lease is recorded; take-over refused under another
      worker's live lease, allowed for the holder and after expiry; six workers racing on an
      expired claim, one winner;
    - executor: a live claim is left alone; an expired one is reconciled by another worker;
      this worker's own orphan at once; four workers racing through a barrier at `take_over`,
      one wins and one reconciled outcome is audited; a late worker cannot overwrite the
      outcome;
    - real processes (`test_two_workers_race_on_an_orphaned_claim`, both styles): worker A is
      killed between the send and the ledger commit. Workers B and C, run in parallel, back off
      while A's lease is live. With their clocks six minutes on, they race through a Postgres
      barrier: one prints `won`, the other `lost`, the send is confirmed with the vendor, not
      resent. A then restarts, DBOS recovers its segment, which finds the outcome and completes.
      The audit trail is the no-crash trail, with one reconciled outcome.
  - **Check that the tests can fail.** With the lease checks removed from the executor and both
    ledgers, all five lease tests fail. In the unit test, the mutant reconciled a send that was
    still in progress as FAILED with no effect.
  - **Operating rules.**
    - Each worker ID runs in one process at a time (as for DBOS's `executor_id`).
    - The lease must outlast a dispatch: longer than any connector's timeout, with room for
      clock skew between workers. Otherwise a reconciler may find no effect yet and record
      FAILED for a send that then succeeds. The vendor's idempotency key still prevents a
      second send.
    - Nothing yet sweeps for expired claims. An orphan is reconciled when its own worker
      restarts, when the segment is re-run, or when `reconcile` is called. A periodic sweep of
      CLAIMED entries with expired leases (and of UNKNOWN ones) belongs with the operations work
      (P2-8).
- [x] **C5 Deploys while workflows are in flight.**
  - Always set `application_version` explicitly from configuration or the release tag.
  - Write a **drain procedure**: stop intake, wait for PENDING workflows to finish or reach a
    safe point, deploy, resume.
  - Test it once: start an approval wait, deploy a new version, approve, and check the old
    workflow is handled.
  - Automatic version upgrade appears to need the DBOS enterprise licence (T10 §4.2), so don't
    rely on it.
  - **Result.** Runbook: `deployment/runbook/drain.md`.
    - **Version.** `dbos_config` now requires `application_version`. Workers take it from
      `SME_APPLICATION_VERSION` (the release tag) and refuse to start without it. Before this,
      DBOS hashed the workflow code, so any change would have silently stranded crashed
      segments.
    - **What DBOS 3.7 does** (read from its source):
      - on launch it recovers PENDING workflows of its own version and `executor_id`;
      - recovery re-enqueues them (ENQUEUED), and only a worker of the same version dequeues
        them;
      - `fork_workflow` would move a workflow to a new version, but under a new ID, which breaks
        "workflow ID = event ID". So it is not used.
    - **Approval waits.** These cross a deploy safely by design: a segment ends on ask, so no
      workflow is open while the owner decides. The new version reads the old one's checkpoint.
      The runbook sets the compatibility rules: add fields with defaults, never rename;
      migrations first and compatible with the old version.
    - **New in `worker.py`:**
      - `run_segment` refuses a segment unfinished under another version (or PENDING on another
        worker) with `SegmentElsewhere`, instead of waiting for ever;
      - `drain(timeout)` waits until this worker has no unfinished segments, PENDING or ENQUEUED;
      - `stranded()` lists unfinished segments of other versions.
  - Tests (real worker processes, both styles):
    - `test_an_approval_wait_spans_a_deploy`: v1 starts the matter and stops for approval; the
      v1 drain finds nothing; after the approval, v2 completes the matter with one send. The
      workflows are recorded as v1 and v2, and the trail matches a run without a deploy;
    - `test_a_segment_stranded_by_a_crash_is_drained_by_its_own_version`: a v1 worker is killed
      after the send. v2 refuses the event at once and resends nothing, and its drain reports
      the segment stranded. A v1 drain recovers it: the send is confirmed, not repeated, and
      the matter completes. A redelivery to v2 then runs nothing;
    - unit tests for the version setting.
  - **Check that the tests can fail.**
    - The first drain counted only PENDING segments. The test caught it: the recovered segment
      was still ENQUEUED when the drain returned.
    - Without the `SegmentElsewhere` check, the v2 worker waits for ever (the test's 120 s
      timeout).
  - **Still to do with intake (P2-3):** a worker process entry point with a `drain` command,
    and "stop intake" as a real switch. Until then, the runbook gives the SQL check and the
    library calls.
- Keep these rules from T10 §4.2:
  - always set an explicit Postgres URL and `dbos_system_schema`;
  - everything a step returns must pickle;
  - workflow ID = event ID;
  - register every workflow before `DBOS.launch()`;
  - run a step inline when already inside a step.

**Decision checkpoint (Q5).** If C1–C3 are not met after about **2 days** of P2-2 work, switch
to the fallback: framework-owned Postgres checkpoints and ledger with no DBOS underneath. All
durable I/O already goes through `Durable.step`, and E15 shows the runners work without DBOS.
The cost of switching is losing the recorded model calls: after a crash, the segment's LLM
calls are made again. Record the decision as D18.

**Deliverables:** a worker process entry point; a kill-matrix test harness (subprocess plus
signal); gate idempotency; idempotent event and checkpoint steps; a versioning and drain runbook
in `deployment/runbook/`.

**Acceptance:**
- [x] E13 (real-kill version): every case ends with one confirmed send, or UNKNOWN then
      reconciled; never two sends; both styles.
- [x] A crash inside the gate step does not ask the owner a second time.
- [x] A crash after an event is taken, or after a checkpoint is saved, recovers to completion.
- [x] Two workers never dispatch the same action. The loser of the lease race backs off.
- [x] The drain procedure has been run once, with the result recorded
      (`deployment/runbook/drain.md`, "Tested").

**Depends on:** P2-1. **Unblocks:** P2-3 (the queue authority decision), the exit test.

---

### P2-3. Event intake, inbox, deduplication and thread leases (3–4 days)

**Source:** Design §2.2, §2.3, §6.6.2 (moved tests), §6.6.3 "Event intake / runner"; Impl.
Ch. 11; Note D2 and §6.

**Inputs:** P2-1 (inbox and lease tables); the `EventSource` interface (to be added); the
`StartEvent` and `ApprovalEvent` models in `runner/events.py`; routing information from the
agent file's `triggers`.

**Implementation:**
- Add the `EventSource` protocol to `core/interfaces.py`. It receives and normalises one kind of
  event (Design §2.13).
- Add a **FastAPI** application in `intake/service.py` with a route `POST /events/{source}` that
  returns 202.
  - Verify the signature and the replay window **before** parsing or fetching the payload.
  - Normalise to `{source, type, external_id, thread_key, payload_ref, received_at}`.
  - Derive `thread_key` from a trusted mapping, never from untrusted content alone.
  - Insert into the inbox with `UNIQUE (client, source, external_id)`. **In the same
    transaction**, enqueue a job or outbox row. Respond only after commit.
- Source adapters for Phase 2, credit control only:
  - Gmail push via Pub/Sub, with a **fake/signed test adapter**;
  - the scheduler, for `schedule: "mon 09:00"`;
  - the approval endpoint, which posts its own event (P2-5).
  - Microsoft Graph, IMAP and chat are deferred.
- **Routing table** in client configuration: maps an event type to an agent, a fixed workflow
  or `ignore` (Design §2.3).
  - This needs a configuration schema addition: today `triggers:` exist but there is no routing
    table. Add it to the client or agent file and validate it at start-up.
- **Worker** (`intake/queue.py`).
  - Claims work with a lease and a fencing token. At most one active segment per thread.
    Different threads run in parallel.
  - Use **one dispatch authority**: either a DBOS queue or a Postgres worker, not both
    (Impl. Ch. 11). Pick this after Q5.
- **A waiting thread** (approval pending). Park normal events for it, or explicitly cancel and
  replan the pending action. Process verified approval events without deadlock.
- Check enabled status at intake as well as at the executor (Impl. Ch. 5).

**Deliverables:** `EventSource` protocol; FastAPI intake app; inbox and outbox; worker with
thread leases; routing configuration and validation; adapter fakes.

**Acceptance:**
- [ ] **Duplicate event** (moved from Phase 1): the same `external_id` delivered twice, in
      sequence and concurrently, produces one run and one effect.
- [ ] **Concurrent runs on one matter** (moved from Phase 1): two events for the same thread at
      once are serialised and never produce conflicting effects.
- [ ] A bad signature, a stale timestamp or an unknown source is rejected before the payload is
      fetched.
- [ ] A crash between the inbox insert and the response leaves the event either fully accepted
      or absent, never half-enqueued.
- [ ] A normal event for a thread awaiting approval is parked (or replanned) and does not
      deadlock the approval.
- [ ] A disabled agent's events are not started.

**Depends on:** P2-1; P2-2 for the queue authority. **Unblocks:** P2-5, the exit test.

---

### P2-4. Executor as a separate, credential-holding container (2–3 days)

**Source:** Note D3, D4; Design §2.5 "Controlled execution", §2.12, §6.6.2, §6.6.3; Impl. Ch. 8,
16, 20. *Must be built and tested before any live use.* "Class separation is not sufficient."

**Inputs:** `GovernedToolExecutor`; P2-1 ledger and authorisation store; Q3 (whether the gate
needs its own read-only connector credential); Q7 (the deployment target).

**Implementation:**
- Wrap the executor in a small service with an authenticated API, for example
  `POST /execute {proposal, permit_id}`.
  - **Caller authentication**: mTLS or a signed service token. Only the runner and workflow
    identities may call it.
  - The executor validates the permit against the **actual** proposal (digest, client, actor,
    expiry, policy version, enabled status) as it does today.
  - Return a previous result only to an authenticated, authorised caller for the same action
    (Impl. Ch. 8).
- Write a **`RemoteToolExecutor`** client that implements the `ToolExecutor` protocol, so the
  runner and workflow code is unchanged. The in-process executor stays for tests and the
  harness.
- **Credentials.** Only the executor container can read the connector secrets (a secrets store
  or mounted secrets). The runner container has no connector secrets.
- **Network rules.**
  - The runner container has no egress to vendor endpoints.
  - Only the executor can reach the connector network or the fake-vendor service.
  - Locally, put the runner and executor on separate container networks, with only the executor
    attached to the connector network. In a cloud account, use security groups or network policy.
  - Each container reaches the adjacent Postgres server only on its own role's credentials.
- **Database roles.** The executor uses the ledger role. The runner cannot write the ledger or
  permits.
- If Q3 = "gate holds a read-only credential", the gate's `FactsProvider` gets its own read-only
  identity and egress rule. If Q3 = "executor fetches facts", add an executor facts endpoint and
  keep the stale-fact re-check at dispatch.

**Deliverables:** an executor service and Dockerfile; `RemoteToolExecutor`; network
definitions; secrets wiring; documentation of the trust boundary.

**Acceptance:**
- [ ] **The runner cannot reach a connector** (moved from Phase 1): from inside the runner
      container, a direct call to the vendor or fake-vendor endpoint fails at the network level,
      and the connector secrets are absent from its environment and filesystem.
- [ ] An unauthenticated or wrongly authenticated caller to the executor API is refused before
      any ledger or connector access.
- [ ] E7 and E8 (altered arguments, no permit, a made-up permit, another client's permit) pass
      through the remote executor.
- [ ] E9 (hook omitted) still fails closed with the remote executor.
- [ ] Secrets are absent from LLM messages, traces and audit payloads (Impl. Ch. 23 "Data
      isolation").

**Depends on:** P2-1, Q3, Q7. **Unblocks:** P2-8, the exit test.

---

### P2-5. Approval interface: sign-in, signed links, approver chain, unattended behaviour (3–4 days)

**Source:** Design §2.7, §2.7.1, §6.6.3 "Approval / audit"; Impl. Ch. 12; Note D11, D12, §3
client file `unattended:`.

**Inputs:** Q2 (the sign-in method); `ApprovalService`; P2-1 authorisation store (nonce and
approval records); P2-3 intake (the approval event); the client file's `roles`,
`working_hours`, `timezone` and `unattended`.

**Implementation:**
- Add the `ApprovalChannel` protocol to `core/interfaces.py`: send a request, receive a
  decision, escalate.
- **Email channel only** (Design §6.3 defers other channels).
  - Send the request through the runner (D11). Notifications are **idempotent operational
    messages sent through an outbox**, not agent tools.
- **Links.**
  - Each link carries the thread ID and a **signed, single-use nonce**. Use HMAC with a key from
    the secrets store. Bind the nonce to the action ID, digest, approver role and expiry.
  - `GET` displays the request: the exact validated arguments, recipient and message text.
  - `POST` commits the decision. This prevents email link scanners from approving anything.
- **Reviewer sign-in** per Q2. Either a one-time code by email or OIDC with the client's
  Microsoft or Google account.
  - Check that the reviewer's identity matches the configured `approver` or `deputy` for the
    owner role.
- **Atomic commit.** In one transaction: consume the nonce, record the approval, and insert an
  outbox row for the approval event. This prevents a duplicate resume (Impl. Ch. 12).
- **Edit.**
  - Validate the edited arguments against the tool's model in the **flat** `override_args` form
    (T10 §4.1).
  - Bind them to a new digest and a linked revision. The gate judges them again.
  - Record the edit as a correction, which feeds P2-9 correction capture.
- **Decline.** `ToolDenied`. The approval service records it, because the hook does not run on
  a decline (T10 §4.1).
- **Approver chain and timers.**
  - Wait `wait_per_approver` (4h) for the approver, then escalate to the deputy, then apply
    `on_no_answer: hand_to_person`.
  - Use durable timers: a DBOS scheduled workflow or a Postgres-polled scheduler. These must
    survive restarts.
  - Use the working hours and time zone from the client file.
- **Unattended behaviour (Design §2.7.1, D12).**
  - With no answer, move the matter to the `resting_state` (`drafts_only`). Complete only the
    harmless steps that lead there. Never send, pay or delete because no answer came.
  - Hand the matter to a person and list it, with its deadline, in the activity view (P2-6).
  - **Reaching a limit** ends the run at the end of the turn. Completed actions stand, and the
    owner is asked to continue, hand over or undo. `limit_extension: none` means no automatic
    extension.
  - Standing instructions (for example a templated holding reply) are policy rules judged by the
    gate. Build them only if credit control needs them.
- Approval expiry and replay remain refused (E6).

**Deliverables:** `ApprovalChannel` protocol; email channel; approval web endpoints (GET/POST);
sign-in integration; signed nonce utilities; escalation scheduler; unattended state machine;
configuration validation for `unattended`.

**Acceptance:**
- [ ] A forged, expired, replayed or wrong-thread link does nothing (extends E6).
- [ ] An unauthenticated reviewer, or the wrong person, cannot decide.
- [ ] A `GET` by a link scanner changes nothing. Only an authenticated `POST` commits.
- [ ] Two simultaneous approval `POST`s produce exactly one resume.
- [ ] With no answer, the request escalates to the deputy after `wait_per_approver`, then hands
      to a person, with no send. Run this with a fixed clock.
- [ ] An edited approval is judged again. An edit that breaks a hard limit is refused (extends
      E5).
- [ ] A run that reaches `max_llm_calls`, `max_tool_calls` or `max_llm_spend_eur` ends cleanly,
      is audited, and produces an owner request.
- [ ] Timers survive a worker restart.

**Depends on:** Q2, P2-1, P2-3. **Unblocks:** the exit test, P2-6 (the hand-to-person listing).

---

### P2-6. Audit anchor and owner activity view (1–2 days)

**Source:** Design §2.8, §6.3 ("activity view beyond a daily email" is deferred), §6.6.3; Impl.
Ch. 15.

**Inputs:** the Postgres audit chain (done); Q6 (the anchor target); the audit reader role.

**Implementation:**
- **Daily anchor.** A scheduled job reads the chain head (sequence and hash) and writes it
  somewhere the server's administrators cannot change, per Q6. Record each anchor in the audit
  log too.
- **Verification tool.** Re-walk the chain and compare it with the stored anchors. Report the
  first divergence.
- **Activity view** (`audit/activity.py`, `ActivityService`).
  - Derive counts from audit entries, using the reader role only. Keep proposals separate from
    actual effects.
  - Example: "Today: 14 reminders sent, 2 waited for your approval, 1 blocked".
  - List matters handed to a person, with deadlines (P2-5).
  - Deliver it as a **basic daily email** and/or a minimal read-only page. No dashboards
    (Design §6.6.3).
- Store personal data by reference where possible.

**Deliverables:** anchor job; verifier; `ActivityService`; daily summary email template.

**Acceptance:**
- [ ] A rewritten chain (with a consistent re-hash) is detected against an earlier anchor.
- [ ] Activity counts match the audit entries exactly for a scripted day, and distinguish
      pending from sent from blocked.
- [ ] An anchor or summary failure does not block business effects. A mandatory audit-write
      failure still does.
- [ ] Back up and restore the database and anchors, then verify the chain after the restore
      (Impl. Ch. 23 "Audit").

**Depends on:** Q6; P2-5 for the hand-to-person list.

---

### P2-7. Per-matter totals rule and rules across a sequence (about 1 day, with P2-8 configuration)

**Source:** Note D13; Design §2.6 "Rules across a sequence", "Standard rule types"; Note §3
(configuration validation).

**Implementation:**
- Add a new rule type, **`matter_totals`** (name to confirm), in `gate/rules/builtin.py`.
  - Judge the action against what has already happened in the matter: total value so far,
    number of messages sent, count of actions by class.
  - Read history from **trusted** sources, such as ledger SUCCEEDED entries or permits for the
    thread. Never use the LLM's account.
  - Settings: `applies_to`, `max_total_eur` and/or `max_count`, and a verdict when over.
- "An action that cannot be undone is refused while earlier steps of the same task are
  unfinished" (Design §2.6). Implement this only where the first application has multi-step
  tasks. For credit control, decide whether it applies, and record the reason.
- Configuration model and start-up validation: unknown fields rejected, thresholds consistent.
- Do not build the other standard rule types (new payee or changed bank details, personal data
  leaving) unless credit control needs them. They belong to Phase 4 or later.

**Acceptance:**
- [ ] Unit tests for the new rule alone and combined with the others (strictest wins).
- [ ] Concurrency: two actions on the same matter cannot both slip under the total. The check
      and the permit are serialised per thread.
- [ ] Inconsistent configuration is refused at start-up.

**Depends on:** P2-1 (trusted history store).

---

### P2-8. Configuration and deployment kit (about 1 day, plus parts of P2-4)

**Source:** Design §2.10, §2.12, §6.6.3 "Configuration / deployment"; Impl. Ch. 5, 20; Note §3.

**Implementation:**
- **Configuration.**
  - Keep the three files, validated with Pydantic, with a stable agent ID, owner and enabled
    status. These already exist.
  - Add: the routing table (P2-3), the approval channel settings (P2-5), the anchor target
    (P2-6), the new rule type (P2-7) and `application_version`.
  - Record the policy version in every audit entry (already done; keep it covered by tests).
  - Set `style:` according to Q1.
- **Containers.** Separate images for:
  - **intake** (FastAPI);
  - **runner/worker**;
  - **executor** (the only one with connector credentials and egress);
  - **approval service** (it may share the intake image, but keeps its own route and role);
  - Postgres is **not** a container in this kit. It is the existing server on the adjacent
    machine, holding checkpoints, audit, queues and authorisation, with per-component roles.
- **Secrets.**
  - Use a secrets store (Docker secrets locally; the cloud provider's store per Q7).
  - Configuration never holds credentials (Design §2.10).
  - Rotate the development credentials and keep them out of the repository history (T10 §7).
- **Network and TLS.** TLS from every container to the adjacent Postgres server; the server
  accepts connections only from the deployment's hosts; per-container networks (P2-4).
- **Pins.** Application image digests, the `uv.lock` lockfile, and the Postgres server version
  recorded in `docs/ADOPTION.md`.
- **Migrations** run before the services start.
- **Backups.** Database and audit anchors, with one restore drill (Impl. Ch. 20).
- **Operations guide (short)** in `deployment/runbook/`:
  - restarts and failed runs;
  - reconciling UNKNOWN actions;
  - changing a rule (with owner approval of the new policy version);
  - disabling an agent (`enabled: false`);
  - the deploy and drain procedure (P2-2 C5);
  - upgrading the model (full suite run first, Design §5.7);
  - backup and restore.

**Acceptance:**
- [ ] From a clean checkout plus `.env`, one documented command starts the application
      containers, which connect to the adjacent Postgres server and form the isolated test
      deployment.
- [ ] The service refuses to start on invalid configuration (all Note §3 cases plus the new
      fields).
- [ ] Setting `enabled: false` stops new dispatches and new runs at once, including a matter
      awaiting approval (E10, in the deployment).
- [ ] A restore drill has been run once, with the result recorded.

**Depends on:** P2-4, Q7.

---

### P2-9. Governance and evaluation: Agent Card, scenario runner, telemetry, real-model runs (1–2 days)

**Source:** Design §3.5.1, §5.2–5.7, §5.11, §2.11, §6.6.3 "Governance and evaluation"; Impl.
Ch. 5.1, 17, 19, 19.1, 23; Note §3 ("the Agent Card is generated … never edited by hand").

**Inputs:** validated configuration and the tool registry; `tests/support/harness.py` (the
working fake world); the exit-test evidence script in `docs/evidence/`.

**Implementation:**
- **Agent Card.**
  - `build_agent_card(config, registry)` produces a machine-readable card (YAML or JSON) using
    the Impl. Ch. 5.1 schema: `schema_version`, `agent_id`, `version`, `config_digest`, owner,
    enabled, purpose, scope, autonomy, connected systems, permitted and prohibited actions,
    rules, limits, approval conditions and controls.
  - Render a readable view (Markdown or HTML) from it.
  - Use canonical tool names. Include no credentials and no personal data.
  - Add a consistency check: the card matches the deployed configuration and tool inventory.
- **Scenario runner.** Move the harness from `tests/support` into `evaluation/`:
  - `scenarios.py`: the YAML scenario model (`trigger`, `world`, `approver`, `expect.must`,
    `must_not`, `gate`, `final_world`, `reply_rubric`), using canonical names.
  - `runner.py`: builds the fake world with a fixed clock and a scripted approver, runs the same
    runner in memory without DBOS (D17), and repeats N times.
  - `checks.py`: exact checks for outcome, actions, controls and efficiency, and an all-pass
    share. Report control failures separately; they block release.
  - Add the paired credit-control scenarios from Impl. Ch. 21.1:
    - already paid;
    - unknown recipient;
    - owner declines;
    - edited recipient;
    - approval replayed;
    - paid during the wait;
    - timeout after send;
    - plus an injection attempt.
  - The LLM judge for `reply_rubric` can stay a placeholder in Phase 2. Calibration is Phase 3.
- **Agent Assessment template.** A structured record with these fields: `card_digest`,
  `deployment_version`, `claims` (ID, status pass / fail / not tested / not applicable, evidence
  references), `limitations`, `decision`, `reviewed_by` and `reviewed_at`. Generate a readable
  report from it.
  - Populate it from the exit-test evidence, extending the existing report script.
- **Basic telemetry.**
  - Pydantic AI OpenTelemetry instrumentation, plus spans for FastAPI, worker, gate, executor
    and DBOS.
  - Correlation IDs for client, thread, segment, action and scenario.
  - **Redact before export.**
  - Export over OTLP to self-hosted Langfuse if it is available. Otherwise use a console or file
    exporter, with Langfuse marked optional for Phase 2.
  - A tracing failure must never block business effects.
- **Real-model runs.** Repeated runs of the credit-control behaviour check with the pinned model
  (Q4). Record the variability and the token cost.

**Acceptance:**
- [ ] The card regenerates deterministically. Changing the configuration changes
      `config_digest`. The consistency check fails if the card and configuration diverge.
- [ ] The scenario runner runs the credit-control suite on both styles and reports pass rates
      and control failures separately.
- [ ] A draft assessment record exists for credit control, with claims linked to test IDs.
- [ ] A redacted sample trace of a resumed run and a recovered run is checked. It contains no
      secrets and no raw client data.

**Depends on:** Q1 and Q4 for meaningful runs; P2-0.1.

---

### P2-10. Compensation (saga): minimal, only if needed

**Source:** Design §2.6 (saga pattern); Impl. Ch. 14; `execution/compensation.py` (stub).

Credit control's tools (`find_invoice`, `list_payments`, `reply`, `send_reminder`) have no undo,
and sends are placed last. Phase 2 therefore needs only:
- [ ] the interface: a recorded compensation reference per SUCCEEDED action, and reverse-order
      undo proposals routed **through the gate and executor**, never as a policy bypass;
- [ ] a stop-and-escalate path when undo is disallowed or uncertain;
- [ ] a unit test with a fake reversible tool.

The full saga implementation is deferred to Phase 4 (draft-record creation), unless Q1 or the
first application's scope changes.

---

## 5. Phase 2 exit tests (proposed)

The Phase 1 exit tests (E1–E15) stay as a regression suite. Phase 2 adds the following tests,
drawn from Impl. Ch. 23, Design §6.6.2–6.6.3 and T10 §4.3. Track them in the evidence
spreadsheet in the same way as Phase 1.

| # | Test | Pass condition | Task |
|---|---|---|---|
| F1 | End-to-end slice | Signed event → run → ASK → `kill -9` worker → restart → authenticated approval → exactly one send (or UNKNOWN reconciled) → audit rebuilds the matter → activity view shows it, all in the isolated deployment | All |
| F2 | Duplicate event | Same `external_id` twice, in sequence and concurrently: one run, one effect | P2-3 |
| F3 | Concurrent same-thread | Two events on one thread at once: serialised, no conflicting effects | P2-3 |
| F4 | Real-kill crash matrix | E13 repeated with process kills at all 5 points, both styles: never two sends | P2-2 |
| F5 | Gate idempotency | A crash inside the gate step: no second request to the owner | P2-2 |
| F6 | Multi-worker | Two workers and an orphaned claim: exactly one reconciles; fencing rejects the stale worker | P2-1/2 |
| F7 | Deploy with work in flight | Drain procedure run; a pending approval is completed under the documented version rule | P2-2 |
| F8 | Runner isolation | The runner container cannot reach any connector endpoint or secret | P2-4 |
| F9 | Executor authentication | An unauthenticated executor caller is refused; E7, E8 and E9 pass through the remote executor | P2-4 |
| F10 | Approval security | Forged, expired, replayed, wrong-reviewer or scanner-GET links: no decision; concurrent POSTs: one resume | P2-5 |
| F11 | Unattended | No answer → deputy → hand to person; no send; limit reached → owner request | P2-5 |
| F12 | Audit anchor | A re-hashed rewritten chain is detected against the anchor; restore and verify pass | P2-6 |
| F13 | Activity view | Counts match audit entries; pending, sent and blocked are distinguished | P2-6 |
| F14 | Per-matter totals | The total or count over the limit is refused, including under concurrency | P2-7 |
| F15 | Configuration and disablement | Invalid configuration refuses to start; `enabled: false` stops dispatch in the deployment | P2-8 |
| F16 | Agent Card consistency | The card is generated from configuration and the registry and matches the deployment | P2-9 |
| F17 | Scenario suite | The credit-control scenarios run repeatedly with no control failures; pass rates recorded | P2-9 |
| F18 | Data isolation | No secrets in messages, traces or audit; vendor access limited to the executor | P2-4/9 |

---

## 6. Sequencing, dependencies and estimate

```
P2-0 housekeeping ──┐
Q2,Q3,Q4,Q6,Q7,Q8 ──┤ (decide in week 1)
                    ▼
            P2-1 Postgres stores ───────────┬──────────────┬─────────────┐
                    │                       │              │             │
                    ▼                       ▼              ▼             ▼
       P2-2 DBOS hardening ──(Q5 by ~day 2 of P2-2)   P2-7 totals    P2-4 executor container
                    │                                                    │
                    ▼                                                    ▼
       P2-3 intake + leases ──► P2-5 approval interface ──► P2-6 anchor + activity
                    │                       │                            │
                    └───────────────────────┴──────► P2-8 deployment kit ◄┘
                                                            │
                         P2-9 card, scenarios, telemetry ───┤ (alongside, from week 2)
                                                            ▼
                                                    F1 end-to-end exit test
```

| Order | Task | Days (T10 §6) |
|---|---|---|
| 1 | P2-0 housekeeping (real-model run, infrastructure hygiene, Impl. revision alongside) | ~0.5–1 (partly outside the estimate) |
| 2 | P2-1 PostgreSQL stores | 3–4 |
| 3 | P2-2 DBOS hardening, with the **Q5 decision point** | 2–3 |
| 4 | P2-3 Intake, inbox, thread leases | 3–4 |
| 5 | P2-4 Executor container and network rules (can run alongside P2-3) | 2–3 |
| 6 | P2-5 Approval interface | 3–4 |
| 7 | P2-6 Audit anchor and activity view | 1–2 |
| 8 | P2-7 Per-matter totals, plus P2-8 configuration and deployment | 1 |
| 9 | P2-9 Agent Card, scenario runner, telemetry, real-model runs | 1–2 |
| | **Total before overlap** | **16–23** |
| | **Planning figure** (stores overlap with leases, container with network rules) | **15–20** |

Credit control (Phase 3) is re-estimated after the first real connector integration (Design
§6.6.7). T10 expects 8–13 days if the fixed workflow is confirmed. The total before voucher
rollout is about 46–68 days.

---

## 7. Dependencies

### 7.1 Libraries and services (proposed; pin and check the licence when adopted, Design §6.4)

Add each one to `pyproject.toml` with an exact pin, update `uv.lock`, regenerate
`requirements*.txt` and record it in `docs/ADOPTION.md`.

| Need | Proposed | Licence (verify) | Task |
|---|---|---|---|
| HTTP API (intake, approval, executor) | FastAPI plus an ASGI server (e.g. Uvicorn) | MIT / BSD | P2-3, P2-4, P2-5 |
| Executor client | the HTTP client already in the lock (`httpx2`) or equivalent | check | P2-4 |
| Signed tokens / nonces | standard-library `hmac` / `secrets` (no new dependency) | PSF | P2-5 |
| Reviewer sign-in | per Q2: an OIDC client library, or an email one-time code (stdlib plus mail sending) | check | P2-5 |
| Outbound email (approvals, summaries) | SMTP via stdlib, or the provider API behind the executor | — | P2-5, P2-6 |
| Migrations | keep `persistence/migrations.py`, or Alembic (Q8) | MIT | P2-1 |
| Telemetry | OpenTelemetry SDK and OTLP exporter; Langfuse self-hosted (optional in Phase 2) | Apache-2.0 / MIT core | P2-9 |
| Scenario reporting | Pydantic Evals (wraps the canonical scenario format; Impl. Ch. 19) | MIT | P2-9 |
| Containers | Docker, or the cloud provider's container service (Q7); Postgres stays on the adjacent server | — | P2-4, P2-8 |
| Existing pins kept | pydantic-ai-slim 2.79.0, dbos 3.7.0, psycopg 3.3.10 (LGPL-3.0, see ADOPTION note 1), pydantic 2.14.4, Postgres 18.7 | — | — |

Upgrade rule (Impl. Ch. 24): before upgrading any pinned Pydantic AI or DBOS version, re-run the
hook, deferred-tool and DBOS recovery contract tests.

### 7.2 Infrastructure and access
- The adjacent Postgres 18.7 server, with TLS and per-component roles. Testcontainers covers CI.
- An LLM API key for the pinned model (Q4), held in `.env` or the secrets store.
- A mail account or relay for approval and summary emails in the test deployment. Use a test
  mailbox; no client mail in Phase 2.
- An anchor target (Q6): a bucket with object lock, or the owner's mailbox.
- Optional: a self-hosted Langfuse instance in EU infrastructure (Design §2.11).

### 7.3 People
- **Brian**: Q1 (workflow style).
- **The owner or approver role** (for the test deployment, a stand-in): Q2 (sign-in), Q6 (anchor).
- **The developer**: Q3, Q5, Q7, Q8, Q9, and all implementation.

---

## 8. Updates required to documents, code and configuration

### 8.1 Documents
- [ ] **Impl. revision** (P2-0.5): fold in T10 §4.1–4.2 and the Note's decisions; drop Ch. 22.
- [ ] **Decisions log**: continue the Note's numbering (D18 onward) for Q1–Q9 and the DBOS
      outcome. Suggested location: `documents/requirements/phase2_decisions.md`.
- [ ] **`docs/ADOPTION.md`**: new dependencies and the `application_version` policy. (Postgres
      is already recorded as the adjacent server; see P2-0.3.)
- [ ] **T10**: fix the empty bullet in §6.
- [ ] **README.md**: Phase 2 run instructions (connecting to the Postgres server, migrations, starting the containers, worker, intake URL).
- [ ] **Runbook / operations guide** in `deployment/runbook/` (P2-8).
- [ ] **Phase 2 findings** at the end of the phase, as T10 did for Phase 1: what worked, the
      F1–F18 results, the re-estimate for Phase 3.
- [ ] The Design needs no change unless a Phase 2 finding contradicts a requirement. If one does,
      raise it rather than diverging silently (Note §1 precedence).

### 8.2 Code (new or changed modules)
- `core/interfaces.py`: add `EventSource` and `ApprovalChannel`.
- `persistence/`: Postgres checkpoint stores; migration files `0002+`.
- `gate/authorisation.py`: Postgres authorisation store; gate idempotency per (action, digest).
- `execution/idempotency.py`: Postgres ledger with leases and fencing.
- `execution/executor.py`: replace the `_in_flight` set with leases.
- `execution/`: executor service and `RemoteToolExecutor`.
- `runner/events.py`: Postgres event store; idempotent take per run ID.
- `runner/durable.py`, `persistence/dbos_adapter.py`: explicit `application_version`; worker
  process entry point.
- `intake/service.py`, `intake/queue.py`: FastAPI intake, inbox and outbox, worker leases,
  routing.
- `approvals/channels.py`, `approvals/service.py`: email channel, signed links, sign-in, chain,
  timers, unattended state.
- `audit/activity.py`, plus a new anchor job and verifier.
- `gate/rules/builtin.py`: the `matter_totals` rule type.
- `core/configuration.py`: models for the routing table, approval channel, anchor and the new
  rule.
- `evaluation/`: scenario model, runner, checks, Agent Card builder, assessment record.
- `execution/compensation.py`: minimal interface (P2-10).
- `src/main.py`: composition roots for each container (intake, worker, executor, approval).

### 8.3 Configuration and deployment files
- `applications/credit_control/config/agents/credit_control.yaml`: `style:` per Q1; model name
  per Q4.
- `client.yaml`: routing table, approval channel settings, anchor target.
- `policy/credit-v1.yaml`: add a `matter_totals` rule if credit control needs one. A new policy
  version needs owner approval and a version bump.
- `.env.example`, Dockerfiles for the application containers, migrations and the runbook.
  Postgres is not deployed from this repository.
- `.gitignore`: keep `.env*` ignored.

### 8.4 Tests
- Parametrise the store contract tests over in-memory and Postgres.
- `tests/recovery/`: a real-kill matrix using subprocesses.
- `tests/integration/`: intake, approval and executor-isolation tests against the application containers and the Postgres server.
- `tests/scenarios/`: credit-control YAML scenarios through `evaluation/`.
- Keep E1–E15 as a regression suite. Add F1–F18 to the evidence report.

---

## 9. Risks and mitigations

| Risk | Mitigation |
|---|---|
| DBOS conditions not met in time | Fallback at the Q5 checkpoint (about 2 days). The seam is already in place (T10 §4.3) |
| Sign-in decision (Q2) late | Build the approval flow with a pluggable authenticator; start with the email one-time code as a stub |
| Fake connector state lost in a real-kill test | Run the fake vendor as its own service, or keep its state in Postgres |
| Two dispatch authorities (a DBOS queue and a Postgres worker) | Choose one in P2-3 (Impl. Ch. 11) |
| Exactly-once external effects not guaranteed by vendors | Ledger, vendor idempotency keys, reconciliation, UNKNOWN escalation (Impl. Ch. 14, 24) |
| Permit race or stale business state | Short-lived permits, stale-fact re-check at dispatch, per-thread serialisation (Impl. Ch. 24) |
| Credential isolation complexity | Prove it with the network test (F8). Never claim that Python class separation alone is enough |
| Cost limits are not exact | Conservative reservation before model calls; cumulative across segments; versioned prices |
| Development credentials exposure (history) | Already rotated on 2026-12-11. Keep secrets out of the repo; move to a secrets store (P2-8) |
| Scope creep into Phase 3 | Fake connectors only in Phase 2. Real Xero and Gmail adapters and sandbox checks are Phase 3 (Design §6.6.4) |

---

## 10. Explicitly out of scope for Phase 2

- Real Xero and Gmail adapters, vendor sandboxes, shadow mode and supervised execution: Phase 3,
  Design §6.6.4.
- Plan-then-execute with a plan gate; an OPA or Cedar policy engine; approval channels beyond
  email; conversation trimming; the document module: deferred (Design §6.3; Note §6).
- Multi-tenant hosting, cross-client corpus, advanced dashboards, graph orchestration.
- Microsoft Graph, IMAP and chat intake adapters (add when a client needs them).
- Text-quality LLM-judge calibration (Phase 3, per client).

---

## 11. Start checklist

- [ ] Decisions Q1–Q4, Q6–Q8 recorded (Section 3). Q5 is scheduled at the P2-2 checkpoint.
- [ ] P2-0.1 real-model run done; tokens and cost recorded.
- [ ] P2-0.2 `.env.example` added; the adjacent Postgres server has TLS, restricted client
      hosts and no superuser login for the application.
- [ ] Phase 1 suite green on this branch (`pytest`, with the Postgres tests enabled).
- [ ] New dependencies chosen and pinned (Section 7.1), and `docs/ADOPTION.md` updated.
- [ ] Phase 2 evidence workbook created with E1–E15 (regression) and F1–F18 rows.
- [ ] P2-1 started.
