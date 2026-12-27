ALTER TABLE toolycity.realtime_trip_lifecycle
  ADD COLUMN planned_start_at timestamptz,
  ADD COLUMN planned_end_at timestamptz,
  ADD CONSTRAINT realtime_trip_lifecycle_planned_bounds_check
    CHECK (planned_start_at IS NULL OR planned_end_at IS NULL
      OR planned_start_at <= planned_end_at);

CREATE TABLE toolycity.realtime_trip_summary (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  service_date date NOT NULL,
  occurrence_kind text NOT NULL
    CHECK (occurrence_kind IN ('scheduled', 'frequency')),
  occurrence_start_seconds bigint,
  terminal_outcome text NOT NULL
    CHECK (terminal_outcome IN ('completed', 'cancelled', 'expired')),
  terminal_reason text NOT NULL
    CHECK (terminal_reason IN (
      'authoritative_source_completion',
      'ordered_terminal_stop_progression',
      'authoritative_cancellation',
      'inactive_expiry'
    )),
  planned_start_at timestamptz,
  planned_end_at timestamptz,
  first_actual_at timestamptz,
  last_actual_at timestamptz,
  accepted_observation_count bigint NOT NULL
    CHECK (accepted_observation_count >= 0),
  actual_span_microseconds bigint
    CHECK (actual_span_microseconds IS NULL OR actual_span_microseconds >= 0),
  terminal_at timestamptz NOT NULL,
  terminal_event_id text COLLATE "C" NOT NULL
    CHECK (terminal_event_id ~ '^[0-9a-f]{64}$'),
  terminal_accepted_at timestamptz NOT NULL,
  terminal_source_dataset_id text COLLATE "C" NOT NULL,
  terminal_source_feed_id text COLLATE "C" NOT NULL,
  terminal_source_scope_id bigint NOT NULL CHECK (terminal_source_scope_id > 0),
  terminal_source_namespace_kind text NOT NULL
    CHECK (terminal_source_namespace_kind IN ('dataset', 'identity_authority')),
  terminal_source_namespace_value text COLLATE "C" NOT NULL,
  finalized_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL,
  CONSTRAINT realtime_trip_summary_instance_unique
    UNIQUE NULLS NOT DISTINCT
      (provider_id, dataset_id, version_id, trip_id, service_date,
       occurrence_kind, occurrence_start_seconds),
  CHECK (
    (occurrence_kind = 'scheduled' AND occurrence_start_seconds IS NULL)
    OR
    (occurrence_kind = 'frequency' AND occurrence_start_seconds IS NOT NULL
      AND occurrence_start_seconds >= 0)
  ),
  CHECK (planned_start_at IS NULL OR planned_end_at IS NULL
    OR planned_start_at <= planned_end_at),
  CHECK (
    (first_actual_at IS NULL AND last_actual_at IS NULL
      AND actual_span_microseconds IS NULL)
    OR (first_actual_at IS NOT NULL AND last_actual_at IS NOT NULL
      AND first_actual_at <= last_actual_at
      AND actual_span_microseconds IS NOT NULL)
  ),
  CHECK (
    (terminal_outcome = 'completed' AND terminal_reason IN (
      'authoritative_source_completion', 'ordered_terminal_stop_progression'
    ))
    OR (terminal_outcome = 'cancelled'
      AND terminal_reason = 'authoritative_cancellation')
    OR (terminal_outcome = 'expired' AND terminal_reason = 'inactive_expiry')
  ),
  CHECK (
    terminal_source_namespace_kind <> 'dataset'
    OR terminal_source_namespace_value = terminal_source_dataset_id
  ),
  CHECK (expires_at > finalized_at)
);

CREATE INDEX realtime_trip_lifecycle_terminal_due_idx
  ON toolycity.realtime_trip_lifecycle
    (terminal_cutoff_at, lifecycle_id)
  WHERE lifecycle_state = 'terminal';

CREATE INDEX realtime_trip_lifecycle_details_due_idx
  ON toolycity.realtime_trip_lifecycle
    (details_eligible_at, lifecycle_id)
  WHERE lifecycle_state = 'finalized';

CREATE INDEX realtime_trip_summary_expiry_idx
  ON toolycity.realtime_trip_summary (expires_at, provider_id, dataset_id);

REVOKE ALL ON TABLE toolycity.realtime_trip_summary FROM PUBLIC;
GRANT SELECT, INSERT, DELETE ON TABLE toolycity.realtime_trip_summary
  TO toolycity_app;
