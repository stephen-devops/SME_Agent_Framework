-- DBOS GO condition 2: the idempotent gate.
--
-- An approval records the permit it was spent for, set in the same UPDATE that spends it. After a
-- crash inside the gate, the next worker finds that grant (find_grant) and returns the permit, or
-- issues it again under the same ID, instead of asking the owner a second time.

ALTER TABLE approval_record ADD COLUMN permit_id text;

-- The gate sets permit_id when it spends an approval, and clears it if it gives the approval back.
REVOKE UPDATE (consumed) ON approval_record FROM sme_gate;
GRANT UPDATE (consumed, permit_id) ON approval_record TO sme_gate;
