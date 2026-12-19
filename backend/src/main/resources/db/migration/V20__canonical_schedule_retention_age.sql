CREATE FUNCTION toolycity.pin_ready_schedule_retention_age(
  p_provider_id text,
  p_dataset_id text,
  p_version_id text
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  pinned boolean := false;
BEGIN
  UPDATE toolycity.schedule_version AS version
  SET retired_at = materializer.completed_at
  FROM toolycity.schedule_import_attempt AS materializer
  WHERE version.provider_id = p_provider_id
    AND version.dataset_id = p_dataset_id
    AND version.version_id = p_version_id
    AND version.visibility_state = 'ready'
    AND version.retired_at IS NULL
    AND materializer.attempt_id = version.materializing_attempt_id
    AND materializer.completed_at IS NOT NULL
  RETURNING true INTO pinned;

  RETURN COALESCE(pinned, false);
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.pin_ready_schedule_retention_age(text, text, text)
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.pin_ready_schedule_retention_age(text, text, text)
TO toolycity_app;
