ALTER TABLE toolycity.storage_budget_state
  ADD COLUMN committed_growth_watermark bigint NOT NULL DEFAULT 0
    CHECK (committed_growth_watermark >= 0),
  ADD COLUMN covered_growth_watermark bigint NOT NULL DEFAULT 0
    CHECK (covered_growth_watermark >= 0);

UPDATE toolycity.storage_budget_state
SET committed_growth_watermark = consumed_since_sample_bytes
WHERE singleton;

ALTER TABLE toolycity.storage_budget_state
  ADD CONSTRAINT storage_budget_growth_coverage_order_ck
  CHECK (covered_growth_watermark <= committed_growth_watermark);

ALTER TABLE toolycity.storage_reservation
  ADD COLUMN staging_consumed_rows bigint NOT NULL DEFAULT 0
    CHECK (staging_consumed_rows >= 0),
  ADD COLUMN staging_consumed_bytes bigint NOT NULL DEFAULT 0
    CHECK (staging_consumed_bytes >= 0),
  ADD COLUMN materialization_consumed_rows bigint NOT NULL DEFAULT 0
    CHECK (materialization_consumed_rows >= 0),
  ADD COLUMN materialization_consumed_bytes bigint NOT NULL DEFAULT 0
    CHECK (materialization_consumed_bytes >= 0),
  ADD COLUMN realtime_consumed_rows bigint NOT NULL DEFAULT 0
    CHECK (realtime_consumed_rows >= 0),
  ADD COLUMN realtime_consumed_bytes bigint NOT NULL DEFAULT 0
    CHECK (realtime_consumed_bytes >= 0);

UPDATE toolycity.storage_reservation
SET staging_consumed_rows = CASE WHEN operation_kind = 'schedule_import'
      THEN consumed_rows ELSE 0 END,
    staging_consumed_bytes = CASE WHEN operation_kind = 'schedule_import'
      THEN consumed_bytes ELSE 0 END,
    realtime_consumed_rows = CASE WHEN operation_kind = 'realtime_history'
      THEN consumed_rows ELSE 0 END,
    realtime_consumed_bytes = CASE WHEN operation_kind = 'realtime_history'
      THEN consumed_bytes ELSE 0 END;

ALTER TABLE toolycity.storage_reservation
  ADD CONSTRAINT storage_reservation_phase_consumption_ck
  CHECK (
    consumed_rows::numeric = staging_consumed_rows::numeric
      + materialization_consumed_rows::numeric + realtime_consumed_rows::numeric
    AND consumed_bytes::numeric = staging_consumed_bytes::numeric
      + materialization_consumed_bytes::numeric + realtime_consumed_bytes::numeric
  );
