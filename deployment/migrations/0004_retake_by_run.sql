-- DBOS GO condition 3: the event read is idempotent per run ID.
--
-- Taking an event records the durable run (DBOS workflow) that took it. If that run crashes after
-- taking the event but before DBOS records the step, the recovered run takes it again and gets it
-- back, instead of failing with EventAlreadyProcessed. Any other taker is still refused (E6).
--
-- The checkpoint save needs no change here: the run ID is already in the checkpoint's data.

ALTER TABLE event ADD COLUMN taken_by text;

REVOKE UPDATE (taken_at) ON event FROM sme_runner;
GRANT UPDATE (taken_at, taken_by) ON event TO sme_runner;
