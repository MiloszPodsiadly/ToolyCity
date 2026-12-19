UPDATE toolycity.schedule_version AS version
SET retired_at = materializer.completed_at
FROM toolycity.schedule_import_attempt AS materializer
WHERE materializer.attempt_id = version.materializing_attempt_id
  AND materializer.provider_id = version.provider_id
  AND materializer.dataset_id = version.dataset_id
  AND materializer.state = 'ready'
  AND materializer.phase = 'complete'
  AND materializer.completed_at IS NOT NULL
  AND version.visibility_state = 'ready'
  AND version.retired_at IS NULL
  AND NOT EXISTS (
    SELECT 1
    FROM toolycity.schedule_dataset_control AS control
    WHERE control.provider_id = version.provider_id
      AND control.dataset_id = version.dataset_id
      AND control.active_version_id = version.version_id
  )
  AND EXISTS (
    SELECT 1
    FROM toolycity.schedule_import_attempt AS alias
    WHERE alias.provider_id = version.provider_id
      AND alias.dataset_id = version.dataset_id
      AND alias.content_version_id = version.version_id
      AND alias.attempt_id IS DISTINCT FROM materializer.attempt_id
      AND alias.state IN ('ready', 'active', 'superseded')
      AND alias.phase = 'complete'
      AND alias.content_identity IS NOT NULL
  );
