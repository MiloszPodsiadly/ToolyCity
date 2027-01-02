CREATE TABLE toolycity.realtime_receipt_shard (
  shard_id smallint PRIMARY KEY CHECK (shard_id BETWEEN 0 AND 15)
);

INSERT INTO toolycity.realtime_receipt_shard (shard_id)
SELECT shard_id
FROM toolycity.realtime_receipt_budget
ORDER BY shard_id;

DO $migration$
BEGIN
  IF (SELECT count(*) FROM toolycity.realtime_receipt_shard) <> 16
     OR (SELECT count(*) FROM toolycity.realtime_receipt_budget) <> 16
     OR EXISTS (
       SELECT 1
       FROM toolycity.realtime_receipt_budget AS budget
       LEFT JOIN toolycity.realtime_receipt_shard AS shard USING (shard_id)
       WHERE shard.shard_id IS NULL
     ) THEN
    RAISE EXCEPTION 'realtime receipt shard inventory is incomplete'
      USING ERRCODE = '23514';
  END IF;
END
$migration$;

ALTER TABLE toolycity.realtime_receipt_budget
  ADD CONSTRAINT realtime_receipt_budget_receipt_shard_fkey
  FOREIGN KEY (shard_id)
  REFERENCES toolycity.realtime_receipt_shard (shard_id)
  NOT VALID;

ALTER TABLE toolycity.realtime_measurement_identity
  ADD CONSTRAINT realtime_measurement_identity_receipt_shard_fkey
  FOREIGN KEY (capacity_shard)
  REFERENCES toolycity.realtime_receipt_shard (shard_id)
  NOT VALID;

ALTER TABLE toolycity.realtime_event_receipt
  ADD CONSTRAINT realtime_event_receipt_receipt_shard_fkey
  FOREIGN KEY (capacity_shard)
  REFERENCES toolycity.realtime_receipt_shard (shard_id)
  NOT VALID;

ALTER TABLE toolycity.realtime_terminal_rejection
  ADD CONSTRAINT realtime_terminal_rejection_receipt_shard_fkey
  FOREIGN KEY (capacity_shard)
  REFERENCES toolycity.realtime_receipt_shard (shard_id)
  NOT VALID;

ALTER TABLE toolycity.realtime_receipt_budget
  VALIDATE CONSTRAINT realtime_receipt_budget_receipt_shard_fkey;
ALTER TABLE toolycity.realtime_measurement_identity
  VALIDATE CONSTRAINT realtime_measurement_identity_receipt_shard_fkey;
ALTER TABLE toolycity.realtime_event_receipt
  VALIDATE CONSTRAINT realtime_event_receipt_receipt_shard_fkey;
ALTER TABLE toolycity.realtime_terminal_rejection
  VALIDATE CONSTRAINT realtime_terminal_rejection_receipt_shard_fkey;

ALTER TABLE toolycity.realtime_measurement_identity
  DROP CONSTRAINT realtime_measurement_identity_capacity_shard_fkey;
ALTER TABLE toolycity.realtime_event_receipt
  DROP CONSTRAINT realtime_event_receipt_capacity_shard_fkey;
ALTER TABLE toolycity.realtime_terminal_rejection
  DROP CONSTRAINT realtime_terminal_rejection_capacity_shard_fkey;

REVOKE ALL ON TABLE toolycity.realtime_receipt_shard FROM PUBLIC;
GRANT REFERENCES (shard_id)
  ON TABLE toolycity.realtime_receipt_shard TO toolycity_app;
