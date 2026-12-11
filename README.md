# SME Agent Framework

A reusable framework for building safe, auditable LLM agents for small businesses.

> **Status: in development. Phase 1, the technical proof of concept.**
> Phase 1 answers one question: can Pydantic AI and DBOS carry the framework's control path, for
> both workflow styles, with no way round the gate? It uses fake connectors only: no live
> credentials, no client data and no real business effects. It is not ready for production use.
> Interfaces, configuration and storage will change in Phase 2.

## What the framework is

Small businesses want agents that do real work, such as chasing an unpaid invoice, answering a
supplier or paying a bill. They also need to stay in control of what an agent may do, and to be
able to show afterwards what it did and why. The framework puts a fixed control path between the
LLM and the business's software, so every application built on it gets the same safety
properties without writing them again.

**The control path.** An agent never calls Xero, Gmail or the bank itself. Every tool call it
wants to make becomes a *proposed action*, and goes through the same path:

1. **Gate.** The gate judges the proposal against the client's policy and returns allow, deny or
   ask. Its rules include:
   - the agent's tool allowlist;
   - money ceilings;
   - first-contact rules for outbound email;
   - one change per turn;
   - default deny.

   An allow carries a short-lived *permit* bound to the exact arguments.
2. **Approval.** On ask, the run ends and the matter waits for the business owner, who can
   approve, edit or decline. Nothing waits inside a running process. The owner's decision is a
   new event that starts the next segment, and the gate judges the action again.
3. **Executor.** The executor is the only component that reaches a connector. Before it
   dispatches anything, it:
   - checks the permit against the actual arguments;
   - re-checks that the agent is still enabled and the policy unchanged;
   - re-checks facts that may have gone stale while approval was pending (for example, the
     invoice has since been paid).

   An action ledger makes every action run at most once. An outcome that is uncertain is
   reconciled with the vendor, never blindly retried.
4. **Audit.** Every decision, approval, dispatch and outcome is written to an append-only,
   hash-chained table in PostgreSQL. If the audit entry cannot be written, nothing is sent.

**Two workflow styles, one control path.**
- **Agent loop:** the LLM decides which tools to call, through Pydantic AI. A governance
  capability hands each call to the gate.
- **Fixed workflow:** ordinary code decides the steps, and the LLM is called once to classify
  the input into a typed result.

Both styles use the same gate, executor, approvals and audit, and the tests check that they
behave identically.

**Configuration.** Each agent is described by three validated YAML files:
- the *agent* file: tools, limits and style;
- the *policy* file: rules and thresholds;
- the *client* file: owner and approvers.

The service refuses to start if they are inconsistent, for example a money tool with no rule
covering it.

**Durability.** Running segments can be wrapped in DBOS workflows on PostgreSQL, so a crash
mid-segment is recovered without sending anything twice. The same runners also work with
in-memory state and no DBOS, which is how most tests run them.

The first application is **credit control** (`applications/credit_control`): it answers invoice
queries and chases overdue invoices.

### Design documents

The documents in `documents/` define the framework. When they disagree, they take precedence in
this order:

1. `SME_Design_v3_1.pdf`: requirements and architecture.
2. `SME_Phase1_Reconciliation_Note.pdf`: decisions D1–D17, the configuration schema, Phase 1
   tasks T1–T10 and exit tests E1–E15. It overrides the implementation document where they
   differ.
3. `SME_Pydantic_Implementation_v2.pdf` ("Impl."): how to build it with Pydantic AI and DBOS.

Pinned versions and licences are recorded in `docs/ADOPTION.md`.

### Phase 1 progress

| Task | Status |
|---|---|
| T1 Repository and pinned versions | done |
| T2 Contracts and configuration | done |
| T3 Tool registry and fake connectors | done |
| T4 Gate | done |
| T5 Executor and action ledger | done |
| T6 Append-only audit in PostgreSQL | done |
| T7 Agent-loop path (Pydantic AI) | done |
| T8 Fixed-workflow path | done |
| T9 DBOS experiment and crash recovery | done |
| T10 Findings and DBOS go / no-go | done: `documents/findings/SME_Phase1_Findings_T10.md` |

### Layout

```
src/sme_agent_framework/
  core/          contracts (ProposedAction, GateDecision, ToolResult), configuration, interfaces
  gate/          SMEGate, rules, authorisation store (approvals, permits)
  execution/     GovernedToolExecutor, action ledger, dispatch-time re-checks
  audit/         audit sinks, hash chain, PostgreSQL sink
  approvals/     approval service (approve / edit / decline)
  runner/        agent-loop runner, fixed-workflow runner, governance capability, durable steps
  persistence/   checkpoints, SQL migrations, DBOS adapter
  connectors/    tool catalogue, connector interfaces, fakes (Xero, Gmail, bank)
  applications/  credit_control: configuration and fixed workflow
deployment/      docker-compose.yaml (PostgreSQL), SQL migrations, runbook scripts
tests/           unit/, integration/ and recovery/ (need PostgreSQL), scenarios/, support/
```

`core/` imports Pydantic but never `pydantic_ai` or DBOS. The gate and executor do not depend on
the agent runtime.

## Installing the requirements

You need:
- **Python 3.12.16**: the exact version is in `.python-version`, and `pyproject.toml` allows only
  3.12.
- **[uv](https://docs.astral.sh/uv/)**: used to install the locked dependencies from `uv.lock`.

The project's virtual environment lives in `.sme_agent_frmwk_venv`. Point uv at it for every
command:

```bash
export UV_PROJECT_ENVIRONMENT=.sme_agent_frmwk_venv

uv python install 3.12.16      # if that interpreter is not already available
uv sync                        # runtime and dev dependencies, exactly as locked
```

Direct dependencies are pinned exactly in `pyproject.toml`, and everything else is pinned in
`uv.lock`:

| Package | Version | Purpose |
|---|---|---|
| `pydantic-ai-slim[anthropic,openai,dbos]` | 2.79.0 | agent runtime, capabilities, deferred tools, DBOS durability |
| `dbos` | 3.7.0 | durable execution |
| `psycopg[binary]` | 3.3.10 | PostgreSQL driver (bundled libpq) |
| `pydantic` | 2.14.4 | typed contracts and configuration |
| `pyyaml` | 6.0.4 | configuration files |
| `python-dotenv` | 1.2.4 | loads LLM API keys from a local `.env` (never committed) |

Without uv, the exported requirement files install the same versions into any Python 3.12
virtual environment:

```bash
pip install -r requirements.txt -r requirements-dev.txt
pip install -e . --no-deps
```

To regenerate them after changing `pyproject.toml`, run:

```bash
uv lock
uv export --no-hashes --no-dev --no-emit-project -o requirements.txt
uv export --no-hashes --only-group dev --no-emit-project -o requirements-dev.txt
```

## Setting up PostgreSQL

PostgreSQL holds the audit log and the DBOS system tables. Phase 1 pins **PostgreSQL 18.7**
(image `postgres:18.7`). Everything else (unit tests, scenarios and the in-memory runners) runs
without a database.

### 1. Start the server

`deployment/docker-compose.yaml` runs a single PostgreSQL container. Credentials are not stored
in it: they come from a local `.env` file in the repository root, which git ignores. Before the
first start:

- copy `.env.example` to `.env` and set `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` and
  `SME_DATABASE_URL`;
- edit the `ports:` line to bind the host address you want, for example `127.0.0.1:5432:5432`
  for a server on your own machine.

```bash
cp .env.example .env    # then edit .env
docker compose --env-file .env -f deployment/docker-compose.yaml up -d
docker compose --env-file .env -f deployment/docker-compose.yaml ps   # wait until healthy
```

The `POSTGRES_*` values only take effect when the data volume is first created. To change the
password of an existing server, change it on the server, then update `.env` to match.

### 2. Tell the framework and the tests where it is

`SME_DATABASE_URL` in `.env` tells the migrations command, the runbook scripts and the Postgres
tests where the server is. They load the repository's `.env` themselves (with `python-dotenv`);
importing the framework as a library never reads it. A variable already set in your shell takes
precedence over `.env`, so you can point a single run elsewhere, or run the tests without the
database:

```bash
SME_DATABASE_URL= uv run pytest    # an empty value: the Postgres tests are skipped
```

Check that the server accepts the credentials, and refuses a wrong password:

```bash
uv run python deployment/runbook/pg_auth_check.py
```

### 3. Create the audit table

Migrations live in `deployment/migrations/`. Each one is applied once, in order, and recorded in
`schema_migrations` in the target schema:

```bash
uv run python -m sme_agent_framework.persistence.migrations --schema sme_audit
```

`0001_audit_log.sql` creates:
- the `audit_entry` table;
- triggers that refuse `UPDATE`, `DELETE` and `TRUNCATE` and check each new entry's link to the
  previous one;
- two `NOLOGIN` roles: `sme_audit_writer` (insert and read) and `sme_audit_reader` (read only).

Creating the roles needs a superuser or `CREATEROLE`. The application then connects and sets
its role to `sme_audit_writer`.

### 4. DBOS

DBOS creates and migrates its own tables when it launches, in the schema named by
`dbos_system_schema` (default `dbos`, see `persistence/dbos_adapter.dbos_config`). It needs no
manual setup beyond a role allowed to create that schema.

## Running the checks

```bash
export UV_PROJECT_ENVIRONMENT=.sme_agent_frmwk_venv

uv run ruff format --check src tests
uv run ruff check src tests
uv run mypy --strict src/sme_agent_framework tests

uv run pytest                # without SME_DATABASE_URL: the Postgres tests are skipped
uv run pytest                # with SME_DATABASE_URL in .env or the shell: includes integration/ and recovery/
uv run pytest -m recovery    # only the DBOS crash-recovery experiments (needs SME_DATABASE_URL)
```

Each PostgreSQL test creates its own uniquely named schemas (`sme_test_*`) and drops them
afterwards, so it never touches `public` or the `sme_audit` schema.

The real-model behaviour check (`-m real_model`) is skipped unless `SME_REAL_MODEL` and a
provider API key are set, for example in a local `.env`.
