-- 0002: the framework's runtime stores in Postgres (Phase 2, P2-1; DBOS GO condition 1).
--
-- Replaces the Phase 1 in-memory stores with the same behaviour:
--   action_ledger     execution.idempotency      (Impl. Ch. 8, 14)
--   permit, pending_proposal, approval_record, turn_slot
--                     gate.authorisation         (Impl. Ch. 4.1, 7, 12; D9)
--   checkpoint        persistence.state          (Impl. Ch. 13)
--   event             runner.events              (Phase 1 event store; the intake inbox is P2-3)
--
-- Applied into the current schema by sme_agent_framework.persistence.migrations. Roles are
-- cluster-wide and created only if missing. Each component gets only what it uses:
--   sme_runner     takes events; reads and writes checkpoints
--   sme_gate       issues permits, records pending proposals, spends approvals, claims turn slots
--   sme_executor   reads and spends permits; owns the action ledger
--   sme_approvals  reads and clears pending proposals; records approvals; puts approval events
-- Times are supplied by the application (its injected clock), as in the in-memory stores.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_runner') THEN
        CREATE ROLE sme_runner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_gate') THEN
        CREATE ROLE sme_gate NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_executor') THEN
        CREATE ROLE sme_executor NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_approvals') THEN
        CREATE ROLE sme_approvals NOLOGIN;
    END IF;
END
$$;

-- Action ledger --------------------------------------------------------------------------------
-- One row per action ID. Every transition is one conditional UPDATE on (state, token); taking
-- over an orphaned claim draws a new token from the sequence, fencing out the old holder.

CREATE SEQUENCE action_ledger_token_seq;

CREATE TABLE action_ledger (
    action_id       text        PRIMARY KEY,
    proposal        jsonb       NOT NULL,
    digest          text        NOT NULL,
    permit_id       text        NOT NULL,
    state           text        NOT NULL CHECK (state IN
                        ('PENDING', 'CLAIMED', 'SUCCEEDED', 'FAILED', 'UNKNOWN', 'COMPENSATED')),
    token           bigint      NOT NULL DEFAULT nextval('action_ledger_token_seq'),
    claimed_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    result          jsonb,
    outcome_audited boolean     NOT NULL DEFAULT false
);

CREATE INDEX action_ledger_state_idx ON action_ledger (state);

-- Authorisation store --------------------------------------------------------------------------

CREATE TABLE permit (
    permit_id      text        PRIMARY KEY,
    action_id      text        NOT NULL,
    digest         text        NOT NULL,
    client_id      text        NOT NULL,
    agent_id       text        NOT NULL,
    thread_id      text        NOT NULL,
    actor_id       text        NOT NULL,
    tool           text        NOT NULL,
    risk           text        NOT NULL,
    policy_version text        NOT NULL,
    issued_at      timestamptz NOT NULL,
    expires_at     timestamptz NOT NULL,
    consumed       boolean     NOT NULL DEFAULT false
);

CREATE INDEX permit_thread_idx ON permit (thread_id);

CREATE TABLE pending_proposal (
    action_id  text        PRIMARY KEY,
    proposal   jsonb       NOT NULL,
    digest     text        NOT NULL,
    reason     text        NOT NULL,
    rule_ids   text[]      NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE approval_record (
    approval_id text        PRIMARY KEY,
    action_id   text        NOT NULL,
    digest      text        NOT NULL,
    reviewer    text        NOT NULL,
    decided_at  timestamptz NOT NULL,
    expires_at  timestamptz NOT NULL,
    consumed    boolean     NOT NULL DEFAULT false,
    -- Insertion order, so the oldest usable approval is spent first, as in memory.
    seq         bigint      GENERATED ALWAYS AS IDENTITY
);

CREATE INDEX approval_record_action_idx ON approval_record (action_id, digest);

CREATE TABLE turn_slot (
    run_id    text   NOT NULL,
    turn      bigint NOT NULL,
    action_id text   NOT NULL,
    PRIMARY KEY (run_id, turn)
);

-- Checkpoints ----------------------------------------------------------------------------------
-- One row per (kind, thread). ``data`` is the whole checkpoint as JSON; saves are
-- compare-and-swap on ``revision``.

CREATE TABLE checkpoint (
    kind       text        NOT NULL CHECK (kind IN ('agent_loop', 'fixed_workflow')),
    thread_id  text        NOT NULL,
    revision   bigint      NOT NULL CHECK (revision >= 1),
    status     text        NOT NULL,
    data       jsonb       NOT NULL,
    updated_at timestamptz,
    PRIMARY KEY (kind, thread_id)
);

-- Events ---------------------------------------------------------------------------------------
-- Each event can be taken once: ``taken_at`` is set by one conditional UPDATE.

CREATE TABLE event (
    event_id   text        PRIMARY KEY,
    kind       text        NOT NULL CHECK (kind IN ('start', 'approval')),
    thread_id  text        NOT NULL,
    body       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    taken_at   timestamptz
);

-- Privileges -----------------------------------------------------------------------------------

REVOKE ALL ON action_ledger, permit, pending_proposal, approval_record, turn_slot, checkpoint,
    event FROM PUBLIC;
REVOKE ALL ON SEQUENCE action_ledger_token_seq FROM PUBLIC;

GRANT SELECT, UPDATE (taken_at) ON event TO sme_runner;
GRANT SELECT, INSERT, UPDATE ON checkpoint TO sme_runner;

GRANT SELECT, INSERT ON permit TO sme_gate;
GRANT SELECT, INSERT, UPDATE, DELETE ON pending_proposal TO sme_gate;
GRANT SELECT, UPDATE (consumed) ON approval_record TO sme_gate;
GRANT SELECT, INSERT ON turn_slot TO sme_gate;

GRANT SELECT, UPDATE (consumed) ON permit TO sme_executor;
GRANT SELECT, INSERT, UPDATE ON action_ledger TO sme_executor;
GRANT USAGE ON SEQUENCE action_ledger_token_seq TO sme_executor;

GRANT SELECT, DELETE ON pending_proposal TO sme_approvals;
GRANT INSERT ON approval_record TO sme_approvals;
GRANT INSERT ON event TO sme_approvals;

DO $$
BEGIN
    EXECUTE format(
        'GRANT USAGE ON SCHEMA %I TO sme_runner, sme_gate, sme_executor, sme_approvals',
        current_schema()
    );
END
$$;
