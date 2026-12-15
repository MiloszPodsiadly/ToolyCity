CREATE FUNCTION toolycity.completed_schedule_staging_has_eligible_rows(
  p_completed_before timestamptz
) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
  SELECT EXISTS (
    SELECT 1
    FROM toolycity.schedule_import_attempt AS attempt
    JOIN toolycity.schedule_version AS version
      ON version.provider_id = attempt.provider_id
     AND version.dataset_id = attempt.dataset_id
     AND version.version_id = attempt.content_version_id
    WHERE attempt.phase = 'complete'
      AND attempt.state IN ('ready', 'active', 'superseded')
      AND attempt.completed_at IS NOT NULL
      AND attempt.completed_at <= p_completed_before
      AND version.visibility_state IN ('ready', 'active', 'superseded')
      AND toolycity.completed_schedule_staging_has_durable_proof(attempt.attempt_id)
      AND toolycity.completed_schedule_staging_has_rows(attempt.attempt_id)
  )
$function$;

REVOKE ALL ON FUNCTION
  toolycity.completed_schedule_staging_has_eligible_rows(timestamptz)
FROM PUBLIC, toolycity_app;

ALTER FUNCTION toolycity.cleanup_completed_schedule_staging_batch(
  timestamptz, timestamptz, integer
) RENAME TO cleanup_completed_schedule_staging_batch_v13;

REVOKE ALL ON FUNCTION
  toolycity.cleanup_completed_schedule_staging_batch_v13(
    timestamptz, timestamptz, integer
  )
FROM PUBLIC, toolycity_app;

CREATE FUNCTION toolycity.cleanup_completed_schedule_staging_batch(
  p_now timestamptz,
  p_completed_before timestamptz,
  p_limit integer
) RETURNS TABLE(rows_deleted integer, work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  result record;
BEGIN
  SELECT * INTO result
  FROM toolycity.cleanup_completed_schedule_staging_batch_v13(
    p_now, p_completed_before, p_limit
  );
  rows_deleted := result.rows_deleted;
  work_remains := toolycity.completed_schedule_staging_has_eligible_rows(
    p_completed_before
  );
  RETURN NEXT;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.cleanup_completed_schedule_staging_batch(
    timestamptz, timestamptz, integer
  )
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.cleanup_completed_schedule_staging_batch(
    timestamptz, timestamptz, integer
  )
TO toolycity_app;
