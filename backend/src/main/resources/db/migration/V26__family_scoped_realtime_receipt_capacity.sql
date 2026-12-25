ALTER TABLE toolycity.realtime_receipt_budget
  DROP CONSTRAINT realtime_receipt_budget_retained_rows_check,
  DROP CONSTRAINT realtime_receipt_budget_retained_bytes_check;

ALTER TABLE toolycity.realtime_receipt_budget
  ADD COLUMN retained_vehicle_rows integer NOT NULL DEFAULT 0,
  ADD COLUMN retained_trip_update_rows integer NOT NULL DEFAULT 0,
  ADD COLUMN retained_service_alert_rows integer NOT NULL DEFAULT 0,
  ADD COLUMN retained_terminal_rejection_rows integer NOT NULL DEFAULT 0;

WITH retained AS (
  SELECT capacity_shard, capability, estimated_bytes
  FROM toolycity.realtime_event_receipt
  UNION ALL
  SELECT capacity_shard, capability, estimated_bytes
  FROM toolycity.realtime_measurement_identity
  UNION ALL
  SELECT capacity_shard, 'terminal_rejection'::text, estimated_bytes
  FROM toolycity.realtime_terminal_rejection
), grouped AS (
  SELECT capacity_shard, capability, count(*)::integer AS rows,
         sum(estimated_bytes)::bigint AS bytes
  FROM retained
  GROUP BY capacity_shard, capability
)
UPDATE toolycity.realtime_receipt_budget AS budget
SET retained_vehicle_rows = COALESCE((
      SELECT grouped.rows FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
        AND grouped.capability = 'vehicle_positions'
    ), 0),
    retained_trip_update_rows = COALESCE((
      SELECT grouped.rows FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
        AND grouped.capability = 'trip_updates'
    ), 0),
    retained_service_alert_rows = COALESCE((
      SELECT grouped.rows FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
        AND grouped.capability = 'service_alerts'
    ), 0),
    retained_terminal_rejection_rows = COALESCE((
      SELECT grouped.rows FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
        AND grouped.capability = 'terminal_rejection'
    ), 0),
    retained_rows = COALESCE((
      SELECT sum(grouped.rows)::integer FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
    ), 0),
    retained_bytes = COALESCE((
      SELECT sum(grouped.bytes)::bigint FROM grouped
      WHERE grouped.capacity_shard = budget.shard_id
    ), 0);

ALTER TABLE toolycity.realtime_receipt_budget
  ADD CONSTRAINT realtime_receipt_budget_vehicle_rows_check
    CHECK (retained_vehicle_rows BETWEEN 0 AND 220000),
  ADD CONSTRAINT realtime_receipt_budget_trip_update_rows_check
    CHECK (retained_trip_update_rows BETWEEN 0 AND 12000),
  ADD CONSTRAINT realtime_receipt_budget_service_alert_rows_check
    CHECK (retained_service_alert_rows BETWEEN 0 AND 12000),
  ADD CONSTRAINT realtime_receipt_budget_terminal_rows_check
    CHECK (retained_terminal_rejection_rows BETWEEN 0 AND 16384),
  ADD CONSTRAINT realtime_receipt_budget_retained_rows_check
    CHECK (retained_rows BETWEEN 0 AND 260384),
  ADD CONSTRAINT realtime_receipt_budget_retained_bytes_check
    CHECK (retained_bytes BETWEEN 0 AND 266633216),
  ADD CONSTRAINT realtime_receipt_budget_lanes_match_check
    CHECK (
      retained_rows = retained_vehicle_rows + retained_trip_update_rows +
        retained_service_alert_rows + retained_terminal_rejection_rows AND
      retained_bytes = retained_rows::bigint * 1024
    );

GRANT UPDATE (
  retained_rows,
  retained_bytes,
  retained_vehicle_rows,
  retained_trip_update_rows,
  retained_service_alert_rows,
  retained_terminal_rejection_rows
)
  ON TABLE toolycity.realtime_receipt_budget TO toolycity_app;
