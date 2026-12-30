CREATE INDEX realtime_vehicle_observations_trip_instance_retention
  ON toolycity.realtime_vehicle_observations
    (trip_instance_id, received_at, observation_id)
  WHERE trip_instance_id IS NOT NULL;

CREATE INDEX realtime_latest_vehicle_state_trip_instance_retention
  ON toolycity.realtime_latest_vehicle_state (status_trip_instance_id)
  WHERE status_trip_instance_id IS NOT NULL;

CREATE INDEX realtime_latest_vehicle_state_position_observation_retention
  ON toolycity.realtime_latest_vehicle_state
    (position_received_at, position_observation_id);

CREATE INDEX realtime_latest_vehicle_state_status_observation_retention
  ON toolycity.realtime_latest_vehicle_state
    (status_received_at, status_observation_id)
  WHERE status_received_at IS NOT NULL;

CREATE INDEX realtime_typed_entity_state_trip_instance_retention
  ON toolycity.realtime_typed_entity_state (trip_instance_id)
  WHERE trip_instance_id IS NOT NULL;

CREATE INDEX realtime_trip_lifecycle_replay_expiry_idx
  ON toolycity.realtime_trip_lifecycle (replay_protection_until, lifecycle_id)
  WHERE lifecycle_state IN ('finalized', 'purged');

DROP INDEX toolycity.realtime_trip_summary_expiry_idx;
CREATE INDEX realtime_trip_summary_expiry_retention_idx
  ON toolycity.realtime_trip_summary
    (expires_at, provider_id, dataset_id, version_id, trip_id, service_date,
     occurrence_kind, occurrence_start_seconds);

GRANT DELETE ON TABLE
  toolycity.realtime_trip_instances,
  toolycity.realtime_trip_lifecycle
TO toolycity_app;
REVOKE DELETE ON TABLE toolycity.realtime_trip_summary FROM toolycity_app;

CREATE FUNCTION toolycity.delete_expired_trip_lifecycle_summaries(
  p_limit integer
) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  deleted_rows integer;
BEGIN
  IF p_limit IS NULL OR p_limit < 1 OR p_limit > 10000 THEN
    RAISE EXCEPTION 'invalid trip lifecycle summary cleanup batch'
      USING ERRCODE = '22023';
  END IF;

  WITH due AS MATERIALIZED (
    SELECT summary.provider_id, summary.dataset_id, summary.version_id,
           summary.trip_id, summary.service_date, summary.occurrence_kind,
           summary.occurrence_start_seconds
    FROM toolycity.realtime_trip_summary AS summary
    WHERE summary.expires_at <= transaction_timestamp()
      AND EXISTS (
        SELECT 1 FROM toolycity.realtime_trip_lifecycle AS lifecycle
        WHERE lifecycle.provider_id = summary.provider_id
          AND lifecycle.dataset_id = summary.dataset_id
          AND lifecycle.version_id = summary.version_id
          AND lifecycle.trip_id = summary.trip_id
          AND lifecycle.service_date = summary.service_date
          AND lifecycle.occurrence_kind = summary.occurrence_kind
          AND lifecycle.occurrence_start_seconds IS NOT DISTINCT FROM
              summary.occurrence_start_seconds
          AND lifecycle.lifecycle_state = 'purged'
      )
    ORDER BY summary.expires_at, summary.provider_id, summary.dataset_id,
             summary.version_id, summary.trip_id, summary.service_date,
             summary.occurrence_kind, summary.occurrence_start_seconds
    LIMIT p_limit FOR UPDATE OF summary SKIP LOCKED
  ), deleted AS (
    DELETE FROM toolycity.realtime_trip_summary AS summary
    USING due
    WHERE summary.provider_id = due.provider_id
      AND summary.dataset_id = due.dataset_id
      AND summary.version_id = due.version_id
      AND summary.trip_id = due.trip_id
      AND summary.service_date = due.service_date
      AND summary.occurrence_kind = due.occurrence_kind
      AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
          due.occurrence_start_seconds
    RETURNING 1
  )
  SELECT count(*)::integer INTO deleted_rows FROM deleted;

  RETURN deleted_rows;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.delete_expired_trip_lifecycle_summaries(integer)
FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
  toolycity.delete_expired_trip_lifecycle_summaries(integer)
TO toolycity_app;

CREATE FUNCTION toolycity.delete_eligible_trip_lifecycle_details(
  p_limit integer
) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  deleted_rows integer;
BEGIN
  IF p_limit IS NULL OR p_limit < 1 OR p_limit > 10000 THEN
    RAISE EXCEPTION 'invalid trip lifecycle detail cleanup batch'
      USING ERRCODE = '22023';
  END IF;

  WITH eligible AS MATERIALIZED (
    SELECT lifecycle.lifecycle_id, instance.trip_instance_id
    FROM toolycity.realtime_trip_lifecycle AS lifecycle
    JOIN toolycity.realtime_trip_instances AS instance
      ON instance.provider_id = lifecycle.provider_id
     AND instance.dataset_id = lifecycle.dataset_id
     AND instance.version_id = lifecycle.version_id
     AND instance.trip_id = lifecycle.trip_id
     AND instance.service_date = lifecycle.service_date
     AND instance.occurrence_kind = lifecycle.occurrence_kind
     AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
         lifecycle.occurrence_start_seconds
    WHERE lifecycle.lifecycle_state = 'finalized'
      AND lifecycle.details_eligible_at <= transaction_timestamp()
      AND EXISTS (
        SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        WHERE summary.provider_id = lifecycle.provider_id
          AND summary.dataset_id = lifecycle.dataset_id
          AND summary.version_id = lifecycle.version_id
          AND summary.trip_id = lifecycle.trip_id
          AND summary.service_date = lifecycle.service_date
          AND summary.occurrence_kind = lifecycle.occurrence_kind
          AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
              lifecycle.occurrence_start_seconds
          AND summary.terminal_outcome = lifecycle.terminal_outcome
          AND summary.terminal_reason = lifecycle.terminal_reason
      )
      AND EXISTS (
        SELECT 1
        FROM toolycity.realtime_vehicle_observations AS observation
        WHERE observation.trip_instance_id = instance.trip_instance_id
          AND NOT EXISTS (
            SELECT 1
            FROM toolycity.realtime_latest_vehicle_state AS latest
            WHERE (latest.position_received_at, latest.position_observation_id) =
                  (observation.received_at, observation.observation_id)
               OR (latest.status_received_at, latest.status_observation_id) =
                  (observation.received_at, observation.observation_id)
          )
      )
    ORDER BY lifecycle.details_eligible_at, lifecycle.lifecycle_id
    LIMIT p_limit FOR UPDATE OF lifecycle SKIP LOCKED
  ), candidates AS MATERIALIZED (
    SELECT candidate.received_at, candidate.observation_id
    FROM eligible
    CROSS JOIN LATERAL (
      SELECT observation.received_at, observation.observation_id
      FROM toolycity.realtime_vehicle_observations AS observation
      WHERE observation.trip_instance_id = eligible.trip_instance_id
        AND NOT EXISTS (
          SELECT 1
          FROM toolycity.realtime_latest_vehicle_state AS latest
          WHERE (latest.position_received_at, latest.position_observation_id) =
                (observation.received_at, observation.observation_id)
             OR (latest.status_received_at, latest.status_observation_id) =
                (observation.received_at, observation.observation_id)
        )
      ORDER BY observation.received_at, observation.observation_id
      LIMIT 1 FOR UPDATE OF observation SKIP LOCKED
    ) AS candidate
  ), deleted AS (
    DELETE FROM toolycity.realtime_vehicle_observations AS observation
    USING candidates
    WHERE observation.received_at = candidates.received_at
      AND observation.observation_id = candidates.observation_id
    RETURNING 1
  )
  SELECT count(*)::integer INTO deleted_rows FROM deleted;

  RETURN deleted_rows;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.delete_eligible_trip_lifecycle_details(integer)
FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
  toolycity.delete_eligible_trip_lifecycle_details(integer)
TO toolycity_app;
