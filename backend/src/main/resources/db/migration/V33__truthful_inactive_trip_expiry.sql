DO $$
DECLARE constraint_name text;
BEGIN
  FOR constraint_name IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'toolycity.realtime_trip_lifecycle'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%terminal_event_id IS NOT NULL%'
      AND pg_get_constraintdef(oid) LIKE '%terminal_outcome IS NOT NULL%'
  LOOP
    EXECUTE format(
      'ALTER TABLE toolycity.realtime_trip_lifecycle DROP CONSTRAINT %I',
      constraint_name
    );
  END LOOP;

  FOR constraint_name IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'toolycity.realtime_trip_lifecycle'::regclass
      AND contype = 'c'
      AND pg_get_constraintdef(oid) LIKE '%terminal_source_feed_id IS NULL%'
      AND pg_get_constraintdef(oid) NOT LIKE '%lifecycle_state%'
  LOOP
    EXECUTE format(
      'ALTER TABLE toolycity.realtime_trip_lifecycle DROP CONSTRAINT %I',
      constraint_name
    );
  END LOOP;
END $$;

ALTER TABLE toolycity.realtime_trip_lifecycle
  ADD CONSTRAINT realtime_trip_lifecycle_terminal_source_coherent_check
    CHECK (
      (terminal_source_dataset_id IS NULL AND terminal_source_feed_id IS NULL
        AND terminal_source_scope_id IS NULL
        AND terminal_source_namespace_kind IS NULL
        AND terminal_source_namespace_value IS NULL)
      OR (terminal_source_dataset_id IS NOT NULL
        AND terminal_source_feed_id IS NOT NULL
        AND terminal_source_scope_id IS NOT NULL
        AND terminal_source_namespace_kind IN ('dataset', 'identity_authority')
        AND terminal_source_namespace_value IS NOT NULL)
    ),
  ADD CONSTRAINT realtime_trip_lifecycle_terminal_evidence_coherent_check
    CHECK (
      (lifecycle_state IN ('active', 'stale')
        AND terminal_outcome IS NULL AND terminal_reason IS NULL
        AND terminal_at IS NULL AND terminal_event_id IS NULL
        AND terminal_accepted_at IS NULL AND terminal_cutoff_at IS NULL
        AND terminal_source_dataset_id IS NULL AND finalized_at IS NULL
        AND details_eligible_at IS NULL AND replay_protection_until IS NULL)
      OR
      (lifecycle_state IN ('terminal', 'finalized', 'purged')
        AND terminal_outcome IS NOT NULL AND terminal_reason IS NOT NULL
        AND terminal_at IS NOT NULL AND terminal_accepted_at IS NOT NULL
        AND terminal_cutoff_at = terminal_accepted_at + interval '30 minutes'
        AND (
          (terminal_outcome = 'expired' AND terminal_event_id IS NULL
            AND terminal_source_dataset_id IS NULL)
          OR
          (terminal_outcome IN ('completed', 'cancelled')
            AND terminal_event_id IS NOT NULL
            AND terminal_source_dataset_id IS NOT NULL)
        )
        AND (
          (lifecycle_state = 'terminal' AND finalized_at IS NULL
            AND details_eligible_at IS NULL AND replay_protection_until IS NULL)
          OR
          (lifecycle_state IN ('finalized', 'purged')
            AND finalized_at IS NOT NULL AND details_eligible_at IS NOT NULL
            AND replay_protection_until IS NOT NULL
            AND details_eligible_at <= replay_protection_until)
        )
      )
    );

ALTER TABLE toolycity.realtime_trip_summary
  ALTER COLUMN terminal_event_id DROP NOT NULL,
  ALTER COLUMN terminal_source_dataset_id DROP NOT NULL,
  ALTER COLUMN terminal_source_feed_id DROP NOT NULL,
  ALTER COLUMN terminal_source_scope_id DROP NOT NULL,
  ALTER COLUMN terminal_source_namespace_kind DROP NOT NULL,
  ALTER COLUMN terminal_source_namespace_value DROP NOT NULL,
  ADD CONSTRAINT realtime_trip_summary_terminal_evidence_coherent_check
    CHECK (
      (terminal_outcome = 'expired' AND terminal_event_id IS NULL
        AND terminal_source_dataset_id IS NULL AND terminal_source_feed_id IS NULL
        AND terminal_source_scope_id IS NULL
        AND terminal_source_namespace_kind IS NULL
        AND terminal_source_namespace_value IS NULL)
      OR
      (terminal_outcome IN ('completed', 'cancelled')
        AND terminal_event_id IS NOT NULL
        AND terminal_source_dataset_id IS NOT NULL
        AND terminal_source_feed_id IS NOT NULL
        AND terminal_source_scope_id IS NOT NULL
        AND terminal_source_namespace_kind IS NOT NULL
        AND terminal_source_namespace_value IS NOT NULL)
    );

CREATE INDEX realtime_trip_lifecycle_inactive_due_idx
  ON toolycity.realtime_trip_lifecycle
    ((COALESCE(last_actual_at, tracking_started_at)), provider_id, dataset_id,
     last_source_feed_id, lifecycle_id)
  WHERE lifecycle_state IN ('active', 'stale');
