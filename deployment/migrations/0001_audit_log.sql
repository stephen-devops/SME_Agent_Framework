-- 0001: append-only, hash-chained audit log (T6; Impl. Ch. 15; D11, D16).
--
-- Applied into the current schema (the first entry of search_path) by
-- sme_agent_framework.persistence.migrations. Roles are cluster-wide and created only if missing.
--
-- Three safeguards, each independent of the others:
--   1. Privileges: the writer role may INSERT and SELECT only; the reader role may SELECT only.
--   2. Triggers: UPDATE, DELETE and TRUNCATE are refused for everyone, superusers included, and an
--      INSERT must extend the chain head (next sequence number, previous entry's hash).
--   3. The hash chain: entry_hash = SHA-256(prev_hash || canonical entry bytes), computed by the
--      application (sme_agent_framework.audit.chain) and checked by verify_chain. Altering or
--      removing any row breaks the chain from that point.
-- A superuser can still disable the triggers and rewrite rows; the chain makes that detectable,
-- and the daily anchor (Phase 2) makes it provable.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_audit_writer') THEN
        CREATE ROLE sme_audit_writer NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sme_audit_reader') THEN
        CREATE ROLE sme_audit_reader NOLOGIN;
    END IF;
END
$$;

CREATE TABLE audit_entry (
    seq            bigint      PRIMARY KEY CHECK (seq >= 1),
    prev_hash      bytea       NOT NULL UNIQUE CHECK (octet_length(prev_hash) = 32),
    entry_hash     bytea       NOT NULL UNIQUE CHECK (octet_length(entry_hash) = 32),
    kind           text        NOT NULL CHECK (kind IN ('decision', 'dispatch', 'outcome', 'approval')),
    client_id      text        NOT NULL,
    agent_id       text        NOT NULL,
    thread_id      text        NOT NULL,
    run_id         text        NOT NULL,
    action_id      text        NOT NULL,
    policy_version text        NOT NULL,
    payload        jsonb       NOT NULL,
    created_at     timestamptz NOT NULL
);

CREATE INDEX audit_entry_thread_idx ON audit_entry (thread_id, seq);
CREATE INDEX audit_entry_action_idx ON audit_entry (action_id, seq);

-- Refuse every change to a recorded entry.
CREATE FUNCTION audit_entry_refuse_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_entry is append-only: % refused', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END
$$;

CREATE TRIGGER audit_entry_no_update_or_delete
    BEFORE UPDATE OR DELETE ON audit_entry
    FOR EACH ROW EXECUTE FUNCTION audit_entry_refuse_change();

CREATE TRIGGER audit_entry_no_truncate
    BEFORE TRUNCATE ON audit_entry
    FOR EACH STATEMENT EXECUTE FUNCTION audit_entry_refuse_change();

-- An insert must extend the chain head: no gaps, no forks, no rewriting of the start.
-- Concurrent writers that skip the application's lock still collide on the primary key.
CREATE FUNCTION audit_entry_check_link() RETURNS trigger
LANGUAGE plpgsql
SET search_path FROM CURRENT
AS $$
DECLARE
    head_seq  bigint;
    head_hash bytea;
BEGIN
    SELECT seq, entry_hash INTO head_seq, head_hash
    FROM audit_entry ORDER BY seq DESC LIMIT 1;
    IF head_seq IS NULL THEN
        head_seq := 0;
        head_hash := decode(repeat('00', 32), 'hex');
    END IF;
    IF NEW.seq <> head_seq + 1 OR NEW.prev_hash <> head_hash THEN
        RAISE EXCEPTION 'audit entry % does not extend the chain head (seq %)', NEW.seq, head_seq
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER audit_entry_extends_chain
    BEFORE INSERT ON audit_entry
    FOR EACH ROW EXECUTE FUNCTION audit_entry_check_link();

-- Privileges.
REVOKE ALL ON audit_entry FROM PUBLIC;
GRANT SELECT, INSERT ON audit_entry TO sme_audit_writer;
GRANT SELECT ON audit_entry TO sme_audit_reader;

DO $$
BEGIN
    EXECUTE format(
        'GRANT USAGE ON SCHEMA %I TO sme_audit_writer, sme_audit_reader', current_schema()
    );
END
$$;
