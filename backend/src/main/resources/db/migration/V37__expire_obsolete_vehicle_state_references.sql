ALTER TABLE toolycity.realtime_latest_vehicle_state
  ALTER COLUMN position DROP NOT NULL,
  ALTER COLUMN position_evidence DROP NOT NULL,
  ALTER COLUMN position_observation_id DROP NOT NULL;

DO $$
DECLARE constraint_name text;
BEGIN
  FOR constraint_name IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'toolycity.realtime_latest_vehicle_state'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%status_observed_at IS NULL%'
      AND pg_get_constraintdef(oid) LIKE '%status_observation_id IS NULL%'
  LOOP
    EXECUTE format(
      'ALTER TABLE toolycity.realtime_latest_vehicle_state DROP CONSTRAINT %I',
      constraint_name
    );
  END LOOP;
END $$;

ALTER TABLE toolycity.realtime_latest_vehicle_state
  ADD CONSTRAINT realtime_latest_vehicle_position_pointer_coherent
    CHECK (
      (position_observation_id IS NULL AND position IS NULL
        AND position_evidence IS NULL)
      OR (position_observation_id IS NOT NULL AND position IS NOT NULL
        AND position_evidence IS NOT NULL)
    ),
  ADD CONSTRAINT realtime_latest_vehicle_status_pointer_coherent
    CHECK (
      (status_observed_at IS NULL AND status_received_at IS NULL
        AND status_observation_id IS NULL)
      OR (status_observed_at IS NOT NULL AND status_received_at IS NOT NULL)
    ),
  ADD CONSTRAINT realtime_latest_vehicle_status_payload_coherent
    CHECK (
      status_observation_id IS NOT NULL
      OR (status_trip_instance_id IS NULL
        AND status_stop_namespace_kind IS NULL
        AND status_stop_namespace_value IS NULL
        AND status_stop_id IS NULL
        AND status_stop_sequence IS NULL
        AND status_occupancy IS NULL
        AND status_occupancy_source_code IS NULL
        AND status_vehicle_stop_status IS NULL
        AND status_vehicle_stop_status_source_code IS NULL)
    );

DROP INDEX toolycity.realtime_latest_vehicle_state_position_observation_retention;
CREATE INDEX realtime_latest_vehicle_state_position_observation_retention
  ON toolycity.realtime_latest_vehicle_state
    (position_received_at, position_observation_id)
  WHERE position_observation_id IS NOT NULL;

DROP INDEX toolycity.realtime_latest_vehicle_state_status_observation_retention;
CREATE INDEX realtime_latest_vehicle_state_status_observation_retention
  ON toolycity.realtime_latest_vehicle_state
    (status_received_at, status_observation_id)
  WHERE status_observation_id IS NOT NULL;
