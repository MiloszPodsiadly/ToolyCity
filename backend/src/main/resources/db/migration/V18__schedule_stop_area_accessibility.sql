ALTER TABLE toolycity.schedule_stop_area
  ADD COLUMN wheelchair_boarding text
    CHECK (wheelchair_boarding IN ('accessible', 'not_accessible', 'inherited', 'unknown', 'other')),
  ADD COLUMN wheelchair_boarding_code text COLLATE "C",
  ADD CONSTRAINT schedule_stop_area_wheelchair_boarding_code_check
    CHECK ((wheelchair_boarding = 'other' AND wheelchair_boarding_code IS NOT NULL)
      OR (wheelchair_boarding IS DISTINCT FROM 'other' AND wheelchair_boarding_code IS NULL));

ALTER TABLE toolycity.schedule_import_staged_stop_area
  ADD COLUMN wheelchair_boarding text
    CHECK (wheelchair_boarding IN ('accessible', 'not_accessible', 'inherited', 'unknown', 'other')),
  ADD COLUMN wheelchair_boarding_code text COLLATE "C",
  ADD CONSTRAINT schedule_import_staged_stop_area_wheelchair_boarding_code_check
    CHECK ((wheelchair_boarding = 'other' AND wheelchair_boarding_code IS NOT NULL)
      OR (wheelchair_boarding IS DISTINCT FROM 'other' AND wheelchair_boarding_code IS NULL));

ALTER TABLE toolycity.schedule_import_attempt
  ADD COLUMN content_identity_version smallint NOT NULL DEFAULT 1
    CHECK (content_identity_version BETWEEN 1 AND 2);

CREATE OR REPLACE VIEW toolycity.schedule_stop_area_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_stop_area AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

GRANT SELECT ON TABLE toolycity.schedule_stop_area_readable TO toolycity_app;
