CREATE INDEX schedule_version_label_resolution_ix
  ON toolycity.schedule_version (
    provider_id,
    dataset_id,
    source_version_label,
    activated_for_service_date,
    effective_start,
    effective_end,
    version_id
  )
  WHERE visibility_state IN ('active', 'superseded')
    AND source_version_label IS NOT NULL;
