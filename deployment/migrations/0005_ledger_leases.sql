-- DBOS GO condition 4: several workers. Each ledger claim is held under a lease.
--
-- claimed_by is the worker (its DBOS executor_id) holding the claim; lease_expires_at is when
-- the hold lapses. take_over, which reconciles an orphaned claim, succeeds only for the holder
-- itself or once the lease has expired, and draws a new fencing token, so of several workers
-- racing on the same orphaned claim exactly one reconciles it. Entries from before this
-- migration have no lease and can be taken over by anyone, as before.
--
-- The executor already has UPDATE on the whole table (migration 0002).

ALTER TABLE action_ledger
    ADD COLUMN claimed_by       text,
    ADD COLUMN lease_expires_at timestamptz;
