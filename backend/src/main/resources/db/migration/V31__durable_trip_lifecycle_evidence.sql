CREATE TABLE toolycity.realtime_trip_lifecycle (
  lifecycle_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  service_date date NOT NULL,
  occurrence_kind text NOT NULL
    CHECK (occurrence_kind IN ('scheduled', 'frequency')),
  occurrence_start_seconds bigint,
  lifecycle_state text NOT NULL
    CHECK (lifecycle_state IN ('active', 'stale', 'terminal', 'finalized', 'purged')),
  tracking_started_at timestamptz NOT NULL,
  first_actual_at timestamptz,
  last_actual_at timestamptz,
  accepted_observation_count bigint NOT NULL CHECK (accepted_observation_count >= 0),
  last_event_id text COLLATE "C" NOT NULL
    CHECK (last_event_id ~ '^[0-9a-f]{64}$'),
  last_source_dataset_id text COLLATE "C" NOT NULL,
  last_source_feed_id text COLLATE "C" NOT NULL,
  last_source_scope_id bigint NOT NULL CHECK (last_source_scope_id > 0),
  last_source_namespace_kind text NOT NULL
    CHECK (last_source_namespace_kind IN ('dataset', 'identity_authority')),
  last_source_namespace_value text COLLATE "C" NOT NULL,
  last_stop_sequence bigint CHECK (last_stop_sequence IS NULL OR last_stop_sequence >= 0),
  last_stop_id text COLLATE "C",
  last_stop_observed_at timestamptz,
  terminal_outcome text
    CHECK (terminal_outcome IN ('completed', 'cancelled', 'expired')),
  terminal_reason text
    CHECK (terminal_reason IN (
      'authoritative_source_completion',
      'ordered_terminal_stop_progression',
      'authoritative_cancellation',
      'inactive_expiry'
    )),
  terminal_at timestamptz,
  terminal_event_id text COLLATE "C"
    CHECK (terminal_event_id IS NULL OR terminal_event_id ~ '^[0-9a-f]{64}$'),
  terminal_accepted_at timestamptz,
  terminal_cutoff_at timestamptz,
  terminal_source_dataset_id text COLLATE "C",
  terminal_source_feed_id text COLLATE "C",
  terminal_source_scope_id bigint CHECK (terminal_source_scope_id IS NULL OR terminal_source_scope_id > 0),
  terminal_source_namespace_kind text
    CHECK (terminal_source_namespace_kind IN ('dataset', 'identity_authority')),
  terminal_source_namespace_value text COLLATE "C",
  finalized_at timestamptz,
  details_eligible_at timestamptz,
  replay_protection_until timestamptz,
  created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
  CONSTRAINT realtime_trip_lifecycle_instance_unique
    UNIQUE NULLS NOT DISTINCT
      (provider_id, dataset_id, version_id, trip_id, service_date,
       occurrence_kind, occurrence_start_seconds),
  CHECK (
    (occurrence_kind = 'scheduled' AND occurrence_start_seconds IS NULL)
    OR
    (occurrence_kind = 'frequency' AND occurrence_start_seconds IS NOT NULL
      AND occurrence_start_seconds >= 0)
  ),
  CHECK (
    (first_actual_at IS NULL AND last_actual_at IS NULL)
    OR (first_actual_at IS NOT NULL AND last_actual_at IS NOT NULL
      AND first_actual_at <= last_actual_at)
  ),
  CHECK (
    (last_stop_sequence IS NULL AND last_stop_id IS NULL AND last_stop_observed_at IS NULL)
    OR (last_stop_sequence IS NOT NULL AND last_stop_id IS NOT NULL
      AND last_stop_observed_at IS NOT NULL)
  ),
  CHECK (
    (last_source_namespace_kind = 'dataset'
      AND last_source_namespace_value = last_source_dataset_id)
    OR last_source_namespace_kind = 'identity_authority'
  ),
  CHECK (
    (terminal_source_dataset_id IS NULL AND terminal_source_feed_id IS NULL
      AND terminal_source_scope_id IS NULL AND terminal_source_namespace_kind IS NULL
      AND terminal_source_namespace_value IS NULL)
    OR (terminal_source_dataset_id IS NOT NULL AND terminal_source_feed_id IS NOT NULL
      AND terminal_source_scope_id IS NOT NULL
      AND terminal_source_namespace_kind IN ('dataset', 'identity_authority')
      AND terminal_source_namespace_value IS NOT NULL)
  ),
  CHECK (
    (lifecycle_state IN ('active', 'stale') AND terminal_outcome IS NULL
      AND terminal_reason IS NULL AND terminal_at IS NULL
      AND terminal_event_id IS NULL AND terminal_accepted_at IS NULL
      AND terminal_cutoff_at IS NULL AND finalized_at IS NULL
      AND details_eligible_at IS NULL AND replay_protection_until IS NULL
      AND terminal_source_dataset_id IS NULL)
    OR
    (lifecycle_state IN ('terminal', 'finalized', 'purged')
      AND terminal_outcome IS NOT NULL AND terminal_reason IS NOT NULL
      AND terminal_at IS NOT NULL AND terminal_event_id IS NOT NULL
      AND terminal_accepted_at IS NOT NULL
      AND terminal_cutoff_at = terminal_accepted_at + interval '30 minutes'
      AND terminal_source_dataset_id IS NOT NULL)
  ),
  CHECK (
    (terminal_outcome = 'completed' AND terminal_reason IN (
      'authoritative_source_completion', 'ordered_terminal_stop_progression'
    ))
    OR (terminal_outcome = 'cancelled'
      AND terminal_reason = 'authoritative_cancellation')
    OR (terminal_outcome = 'expired' AND terminal_reason = 'inactive_expiry')
    OR terminal_outcome IS NULL
  ),
  CHECK (
    (lifecycle_state IN ('active', 'stale', 'terminal')
      AND finalized_at IS NULL AND details_eligible_at IS NULL
      AND replay_protection_until IS NULL)
    OR (lifecycle_state IN ('finalized', 'purged')
      AND finalized_at IS NOT NULL AND details_eligible_at IS NOT NULL
      AND replay_protection_until IS NOT NULL
      AND details_eligible_at <= replay_protection_until)
  )
);

REVOKE ALL ON TABLE toolycity.realtime_trip_lifecycle FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE ON TABLE toolycity.realtime_trip_lifecycle
  TO toolycity_app;
GRANT USAGE, SELECT ON SEQUENCE
  toolycity.realtime_trip_lifecycle_lifecycle_id_seq TO toolycity_app;
