# SME Agent Framework: Phase 1 Findings (T10)

**Phase 1, technical proof of concept.** Task T10 of `../SME_Phase1_Reconciliation_Note.pdf`.
December 2026.

T10 asks for a short write-up covering four things:
- what worked;
- what the libraries do differently from the implementation document ("Impl.");
- a go or no-go on DBOS;
- a revised estimate for Phase 2.

The Reconciliation Note says Phase 1 answers one question: *can Pydantic AI and DBOS carry the
framework's control path, for both workflow styles, without a way round the gate?*

## 1. Summary

**Answer to the Phase 1 question: yes.**
- **The control path works with Pydantic AI on both styles.** The agent loop and the fixed
  workflow share one gate, executor, approval service and audit log.
- **No way round the gate was found.** The executor refuses to act on its own if it gets:
  - no permit, or one made up or issued to another client;
  - arguments altered after the permit was issued;
  - a call from an agent whose governance hook was removed.
- **All 15 exit tests pass** (E1–E15; 79 distinct test cases). The evidence is in
  `docs/evidence/Phase 1 Exit Test Results.xlsx`.

**DBOS: conditional GO.**
- **What passed:** DBOS 3.7.0 met the T9 requirements. Every injected crash ended with one
  confirmed send, or an UNKNOWN outcome awaiting reconciliation, and never two sends.
- **Why it is conditional:** the crashes were simulated in one process, and the framework's
  stores were in memory.
- **Conditions:** the five in Section 4.3 must be met early in Phase 2, before anything relies on
  recovery. The most important is moving the ledger, checkpoints, approvals and events to
  PostgreSQL. That work is needed with or without DBOS.
- **The fallback stays cheap.** DBOS sits behind one seam (`runner/durable.py`), so the note's
  fallback remains about a day's work if a condition fails.

**Revised Phase 2 estimate: 15–20 developer days**, up from the Design's 10–15 (Section 6). The
work Phase 1 already did on the gate, executor, audit and configuration saves time. The increase
comes from:
- the PostgreSQL stores;
- intake and thread leases;
- the authenticated approval interface;
- a real process-kill recovery matrix.

None of these were in the Phase 1 scope.

## 2. What was built

| Area | Phase 1 implementation | Task |
|---|---|---|
| Contracts and configuration | `ProposedAction`, `GateDecision`, `ToolResult`; three YAML files (agent, policy, client) validated at start-up | T2 |
| Registry and fakes | Canonical dotted names (D5); fake Xero, Gmail and bank with attempts and effects recorded separately and fault injection | T3 |
| Gate | Allowlist first, four rule types, strictest wins, default deny (D8), one change per turn (D9), FactsProvider (D10) | T4 |
| Executor | Permit bound to the argument digest, action ledger (PENDING … COMPENSATED), repeat-safe dispatch, stale-fact and enabled-status re-checks, reconciliation | T5 |
| Audit | Append-only, hash-chained `audit_entry` table in PostgreSQL 18.7; triggers refuse UPDATE, DELETE and TRUNCATE; separate writer and reader roles | T6 |
| Agent-loop path | `SMEGovernanceCapability`, `PydanticRunner`, approve, edit and decline across run segments | T7 |
| Fixed-workflow path | One typed LLM judgement, then plain code through the same gate and executor | T8 |
| DBOS experiment | Segment workflows keyed by event ID; crash injection at the four required points and one more | T9 |

**Size:** about 5,400 lines of source and 5,900 lines of tests. The full suite has 478 tests:
429 run without a database, 48 need PostgreSQL and 1 needs a real model. `ruff` and `mypy --strict` are clean.

## 3. What worked

1. **Pydantic AI's capability hook is a sound place to enforce.**
   - `before_tool_execute` receives validated arguments before any effect.
   - It can refuse a call (`SkipToolExecution`) or defer it for approval (`ApprovalRequired`).
   - The hook runs again when an approved call resumes, so the gate re-judges every approved call
     against the trusted approval store. `ctx.tool_call_approved` is never treated as authority.
2. **Ending the run on ask, and resuming on a new event, works cleanly.**
   - The conversation round-trips through `ModelMessagesTypeAdapter`.
   - Pending calls are restored with their original action IDs, and the run resumes with
     `DeferredToolResults`.
   - Running limits (LLM calls, tool calls, estimated spend) count across segments.
3. **The executor's independent checks closed every bypass tested (E7–E9).** Without the
   governance hook, tools fail closed because no permit exists.
4. **Both styles behave identically through the control path (E14).** This was checked by
   comparing verdicts, rule IDs, audit trails, sends and payments.
5. **The fixed workflow was cheaper and more constrained for credit control.**
   - The same E4 matter took **1 LLM call** on the fixed workflow and **4** on the scripted agent
     loop.
   - In the fixed workflow, recipients come from trusted data and message text from templates.
     The LLM only classifies the email (intent and invoice ID).
   - This supports the Design's principle 7 for the open question on which style credit control
     should use (Section 5).
6. **The audit log held under concurrency and crashes.**
   - Concurrent writers keep one chain.
   - Tampering (an altered or removed row) is detected.
   - If an entry cannot be written, nothing is dispatched.
7. **DBOS recovered every injected crash without a second send (E13), on both styles.**
   - 11 crash cases, plus the vendor-search-down case and duplicate-event replay.
   - The audit trail after recovery was identical to a run with no crash.
   - The action ledger, not DBOS, prevents the second send: an interrupted dispatch is
     reconciled with the vendor (Impl. Ch. 14).
8. **The runner stays independent of DBOS (E15, D17).** The same runner classes ran unchanged in
   memory and inside DBOS workflows. Only the durable-step seam and the agent's `DBOSDurability`
   capability differ.

## 4. Differences from the implementation document

### 4.1 Pydantic AI 2.79.0

| Impl. says or assumes | What pydantic-ai 2.79.0 does | What Phase 1 did |
|---|---|---|
| Tool functions take flat typed parameters (`invoice_id: str`); the hook passes `args` straight to `registry.proposal` (Ch. 9, 10) | A tool whose single parameter is a Pydantic model has that model flattened into the schema. The hook receives `{'args': Model}`, not the flat fields | Every tool takes its argument model as one parameter `args`. The hook unwraps it and refuses anything else ("unexpected tool arguments") |
| `ApprovalRequired()` with no data (Ch. 9) | `ApprovalRequired(metadata)` carries data out in `DeferredToolRequests.metadata` | The action ID, digest, tool, arguments, reason and rule IDs travel in the metadata and are saved in the checkpoint |
| Edited arguments are passed back with `ToolApproved(override_args=...)` (Ch. 12) | `override_args` takes the **flat** form, not the `{'args': ...}` form the hook receives | Edits are passed flat and re-validated against the tool's model before the gate judges them |
| A declined call is answered with `ToolDenied` (Ch. 12) | `ToolDenied` does not run the hook at all | Correct, and safe. The decline is recorded by the approval service, not by the hook |
| `UsageLimits(request_limit, tool_calls_limit)` bounds the run (Ch. 10) | Exceeding a limit raises `UsageLimitExceeded`, and any exception inside a run **loses the run's message history** | Limits are enforced gracefully in `before_model_request` with `SkipModelRequest`, so the conversation and the outcome of every call already made are kept. `UsageLimits` stays only as a backstop |
| Usage is carried across segments (Ch. 10) | The `usage=` object passed to `agent.run` is **modified in place** | The runner passes a deep copy and saves the result |
| "Test batches containing ASK and ALLOW" (Ch. 10) | In a batch, the allowed reads run and only the ask is deferred. `ctx.run_step` is 0 for the resumed call and 1 for the next model request | Confirmed. Change-making tools are marked `sequential=True`, and the turn number used for one change per turn (D9) comes from `run_step` |
| `d.permits.require(action_id)` in the tool wrapper (Ch. 10) | — | The wrapper **takes and removes** the permit (`pop`), so a cached permit is never reused. The executor checks it against the store anyway |
| Underscore tool names (`xero_find_invoice`) | — | Dotted canonical names everywhere people read them (D5); runtime names (`xero__find_invoice`) only at the Pydantic AI boundary |

### 4.2 DBOS 3.7.0 and `pydantic_ai.durable_exec.dbos`

| Impl. says or assumes | What the libraries do | What Phase 1 did |
|---|---|---|
| `DBOSDurability(parallel_execution_mode='sequential')` makes the agent durable (Ch. 13.1) | Correct, but it records **model requests only**. Function tools run in workflow code, not as steps, unless marked to run as child workflows | The gate decision and the executor call are recorded explicitly as DBOS steps through `runner/durable.py` (`sme.gate`, `sme.execute`). So are the event, configuration and checkpoint load and save |
| Module-level `@DBOS.step()` and `@DBOS.workflow()` decorators (Ch. 13.1) | Dynamic registration (`DBOS.workflow(name=...)(fn)`) and inline steps (`DBOS.run_step_async`) both work. Registration must happen before `DBOS.launch()` | One workflow per style (`sme.<style>.segment`), registered at process start; inline named steps |
| "Avoid nested steps" (Ch. 13.1) | A step started inside a step is not recorded separately | `DBOSDurable` runs a step inline when it is already inside one |
| Configure DBOS with a PostgreSQL system database (Ch. 13.1) | Without a URL, DBOS **defaults to SQLite**. `dbos_system_schema` puts its tables in a chosen schema of an existing database | The PostgreSQL URL and schema are always set explicitly (`dbos_config`) |
| Recorded results restore state (Ch. 13) | Step results and exceptions are stored with **pickle** by default | `ExecutionRefused` had to become picklable. Anything returned from a step must pickle |
| Stable workflow IDs derived from segment IDs (Ch. 13.1) | A second start with the same workflow ID returns the existing workflow | Workflow ID = event ID, so a replayed event never runs a second segment (tested) |
| Recovery after a crash (Ch. 13.1) | On `DBOS.launch()`, workflows left PENDING by this executor are re-queued and resumed. Recorded steps return their results; the first unrecorded step runs again. A cancelled task leaves the workflow PENDING | Matches Impl. A recovered segment took roughly 3–5 s in tests, mostly queue and notification polling |
| Maintain version compatibility until in-flight workflows drain (Ch. 13.1) | DBOS tags workflows with an application version derived from the registered code. A pending workflow is recovered only by the same version unless that is managed (`application_version`; automatic upgrade appears to need the enterprise licence) | **Not tested.** Phase 2 must set `application_version` explicitly and define a drain procedure for deploys |
| At a crash after the effect, "ledger reconciliation is required" (Ch. 13.1, 14) | Correct: DBOS re-runs an interrupted executor step | The executor now treats a claim not running in this process as orphaned and reconciles it with the vendor before reporting. It never dispatches again |

### 4.3 DBOS: go or no-go

**Recommendation: GO, conditionally.** Section 6.6.2 of the Design requires the experiment to
prove six things:
- saving pending calls, the conversation and action IDs;
- ending the run for approval;
- resuming on a new event;
- recovering after an injected crash;
- no repeat of confirmed effects;
- reconciliation rather than blind retries.

All six were demonstrated (E4, E13, E15). DBOS adds recorded model calls, so a recovered segment
doesn't pay for them twice, and automatic resumption within a segment. It doesn't replace the
framework's own ledger and checkpoints, and Impl. Ch. 13 already says it shouldn't.

**What the experiment did not prove,** each of which is a condition of the GO:

1. **A real process kill.** The crash was simulated by cancelling the segment's task, which leaves
   DBOS exactly as a dead process would. But the ledger, authorisation store, events and
   checkpoints were in-memory stores, kept by the test. Condition: implement them in PostgreSQL
   (also required by Impl. Ch. 13–14 and the fallback), then repeat the E13 matrix with
   `kill -9` on a worker process.
2. **A crash inside the gate step.** This is a fifth injection point beyond the note's four.
   - The gate allows an approved action and spends the approval, then the process dies before
     DBOS records the decision.
   - On recovery the gate judges the call again, finds no unused approval, and **asks the owner a
     second time**. Safe (nothing sent), but a poor experience. This is tested and documented.
   - Condition: make the gate idempotent per action and digest, so it returns the permit it
     already issued for that approval.
3. **Two small non-idempotent windows.** A crash after an event is taken, or after a checkpoint
   is saved, but before DBOS records that step, would make the recovered segment fail rather than
   complete. Neither is exercised. Condition: make the event read and the checkpoint save
   idempotent per run ID.
4. **Multiple workers.** Orphan detection uses an in-process "in flight" set. Condition: claim
   leases with fencing tokens. These are needed for thread leases in Phase 2 anyway.
5. **Deploys during in-flight workflows.** Condition: an explicit `application_version` and a
   drain procedure, tested once.

**When to switch to the fallback.** If conditions 1–3 cannot be met within about two days of
Phase 2 work, use the note's fallback: the framework's own PostgreSQL checkpoints and ledger
without DBOS. The cost of switching is small because:
- all durable I/O already goes through one interface (`Durable.step`);
- the runners run unchanged without DBOS (E15).

What would be lost is the recorded model calls: after a crash, the segment's LLM calls would be
made again.

## 5. Input to the open questions (Reconciliation Note Section 6)

- **Which style credit control uses (owner: Brian).** Phase 1 supports the **fixed workflow**:
  - one LLM call per matter, against four for the agent loop on the same matter;
  - recipients from trusted data and replies from templates;
  - the LLM limited to a typed classification.

  The agent loop gave the same control outcomes (E14) but more model calls and more
  LLM-influenced arguments. Real token costs were not measured: the real-model behaviour test was
  not run in Phase 1 (no API key in this environment). Running it is the first task in Phase 2.
- **Approver sign-in, the FactsProvider source, and the model and region.** Phase 1 does not
  change these questions. Two notes:
  - Phase 1 used a fake FactsProvider, checked again at dispatch.
  - The spend limit uses a versioned price table (`ModelPrice`), so the pinned model fixes only
    that table.

## 6. Revised Phase 2 estimate

The Design (§6.6.7) allows **10–15 developer days** for the minimum viable framework and asks for
a re-estimate after Phase 1. The estimate below is built up from the Phase 2 scope in Design
§6.6.3, the Reconciliation Note's Section 6 and the conditions in Section 4.3. It credits what
Phase 1 already delivered.

| Phase 2 work | Days | Notes |
|---|---|---|
| PostgreSQL stores: ledger, checkpoints (revision CAS), approvals and permits, events | 3–4 | Required with or without DBOS; replaces the in-memory stores |
| DBOS hardening: real-kill E13 matrix, gate idempotency, idempotent event and checkpoint steps, versioning and drain | 2–3 | The GO conditions (Section 4.3) |
| Intake: FastAPI endpoint, authenticated events, inbox with deduplication, thread leases, duplicate-event and concurrent-run tests | 3–4 | Moved from Phase 1 by the note |
| Executor as a separate container with its own credentials and network rules; test that the runner cannot reach a connector | 2–3 | Moved from Phase 1 by the note |
| Approval interface: reviewer sign-in, signed single-use links, approver chain, unattended behaviour | 3–4 | Depends on the sign-in decision |
| Audit anchor (daily) and the owner activity view | 1–2 | |
| Per-matter totals as a rule type (D13); configuration and deployment | 1 | |
| Agent Card, scenario runner, telemetry, real-model behaviour runs | 1–2 | Partly in place: fake world, scenarios, exit-test evidence script |
| **Total, before overlap** | **16–23** | |
| **Planning figure** | **15–20** | Some items overlap (stores and leases; container and network rules) |

**Basis and caveats.**
- **Phase 1 effort was not recorded in developer hours,** so the estimate is built up from the
  work items rather than scaled from Phase 1's actual effort. Phase 1 was done in AI-assisted
  sessions, so its calendar time is not a measure of developer-days. From Phase 2 on, record
  hours by shared and client-specific work, as Design §6.6.9 asks.
- **Credit control (Phase 3).** The Design allows 10–15 days. Phase 1 already provides its
  configuration and fixed workflow, which should save 2–3 days if the fixed-workflow style is
  confirmed. Re-estimate after the first real connector integration (Xero or Gmail sandbox), as
  the Design asks.
- **Total before voucher rollout.** With Phase 2 at 15–20 days and credit control at 8–13, the
  total moves from 43–65 to about **46–68 days**, all other phases unchanged.

## 7. Limits of this evidence

- **Fake connectors only.** There were no vendor sandboxes, live credentials or business effects.
  The vendor's idempotency and search behaviour is assumed from the fakes, which follow the
  documented connector contract.
- **Crash recovery was simulated in-process** (Section 4.3, condition 1).
- **The real-model behaviour check was not run.** Every control test used scripted models
  (`FunctionModel`), which is what the note asks for in control tests. The one real-model run T7
  asks for is outstanding.
- **Development infrastructure.**
  - PostgreSQL ran without TLS, on a LAN address, with a superuser login.
  - The development password was committed to the repository history and pushed to the remote,
    then rotated on 2026-12-11. Credentials now live only in the local `../../.env`.
  - None of this is acceptable beyond a private development network.
- **The evidence files are local only.** `../../docs/evidence` (the spreadsheet, the JUnit XML and the
  script that generates them) is excluded by `.gitignore`. Commit it, or archive it elsewhere, if
  it is to be part of the handover pack.

## References

- `../SME_Design_v3_1.pdf`: §6.6.2 (Phase 1), §6.6.3 (Phase 2), §6.6.7 (effort).
- `../SME_Phase1_Reconciliation_Note.pdf`: Section 5 (T1–T10, E1–E15) and Section 6.
- `../SME_Pydantic_Implementation_v2.pdf`: Ch. 9, 10, 12, 13, 13.1, 14, 22.
- `../../docs/ADOPTION.md`: pinned versions and licences.
- `docs/evidence/Phase 1 Exit Test Results.xlsx`, `../../docs/evidence/exit_tests_junit.xml` and
  `docs/evidence/exit_test_report.py`.
- Key code:
  - `../../src/sme_agent_framework/runner/governance.py`
  - `../../src/sme_agent_framework/runner/durable.py`
  - `../../src/sme_agent_framework/persistence/dbos_adapter.py`
  - `../../src/sme_agent_framework/execution/executor.py`
- Key tests:
  - `../../tests/recovery/test_dbos_recovery.py`
  - `../../tests/support/durable.py`
