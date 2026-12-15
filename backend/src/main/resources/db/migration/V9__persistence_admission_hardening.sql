UPDATE toolycity.schedule_version AS version
SET content_identity = NULL
FROM toolycity.schedule_import_attempt AS attempt
WHERE attempt.attempt_id = version.materializing_attempt_id
  AND attempt.admission_purpose = 'controlled_validation'
  AND version.content_identity IS NOT NULL;

CREATE OR REPLACE VIEW toolycity.schedule_version_readable
  WITH (security_barrier = true) AS
SELECT version.*
FROM toolycity.schedule_version AS version
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1
    FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_agency_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_agency AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_operator_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_operator AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_route_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_route AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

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

CREATE OR REPLACE VIEW toolycity.schedule_stop_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_stop AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_service_calendar_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_service_calendar AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_calendar_weekly_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_calendar_weekly AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_calendar_exception_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_calendar_exception AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_route_shape_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_route_shape AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_shape_point_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_shape_point AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_trip_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_trip AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_stop_time_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_stop_time AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE VIEW toolycity.schedule_frequency_window_readable
  WITH (security_barrier = true) AS
SELECT row.* FROM toolycity.schedule_frequency_window AS row
JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE OR REPLACE FUNCTION toolycity.guard_realtime_trip_schedule_write()
RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  version_state text;
  admission_purpose text;
BEGIN
  SELECT version.visibility_state, attempt.admission_purpose
    INTO version_state, admission_purpose
  FROM toolycity.schedule_version AS version
  LEFT JOIN toolycity.schedule_import_attempt AS attempt
    ON attempt.attempt_id = version.materializing_attempt_id
  WHERE version.provider_id = NEW.provider_id
    AND version.dataset_id = NEW.dataset_id
    AND version.version_id = NEW.version_id
  FOR SHARE OF version;

  IF version_state IS NULL
    OR version_state NOT IN ('ready', 'active', 'superseded')
    OR admission_purpose = 'controlled_validation'
  THEN
    RAISE EXCEPTION 'trip instance schedule is unavailable'
      USING ERRCODE = '23503';
  END IF;

  IF NEW.occurrence_kind = 'frequency' THEN
    IF NEW.occurrence_start_seconds IS NULL
      OR NOT EXISTS (
        SELECT 1
        FROM toolycity.schedule_frequency_window AS frequency
        WHERE frequency.provider_id = NEW.provider_id
          AND frequency.dataset_id = NEW.dataset_id
          AND frequency.version_id = NEW.version_id
          AND frequency.trip_id = NEW.trip_id
          AND frequency.start_seconds <= NEW.occurrence_start_seconds
          AND NEW.occurrence_start_seconds < frequency.end_seconds
          AND frequency.headway_seconds > 0
          AND (frequency.semantics <> 'exact_headway_schedule'
            OR mod(
              NEW.occurrence_start_seconds - frequency.start_seconds,
              frequency.headway_seconds
            ) = 0)
      )
    THEN
      RAISE EXCEPTION 'frequency trip instance is outside its schedule window'
        USING ERRCODE = '23514';
    END IF;
  ELSIF NEW.occurrence_kind = 'scheduled' AND EXISTS (
    SELECT 1
    FROM toolycity.schedule_frequency_window AS frequency
    WHERE frequency.provider_id = NEW.provider_id
      AND frequency.dataset_id = NEW.dataset_id
      AND frequency.version_id = NEW.version_id
      AND frequency.trip_id = NEW.trip_id
  )
  THEN
    RAISE EXCEPTION 'scheduled trip instance conflicts with frequency schedule'
      USING ERRCODE = '23514';
  END IF;

  RETURN NEW;
END
$function$;

DROP TRIGGER realtime_trip_instances_schedule_guard
  ON toolycity.realtime_trip_instances;
CREATE TRIGGER realtime_trip_instances_schedule_guard
  BEFORE INSERT OR UPDATE OF provider_id, dataset_id, version_id, trip_id,
    occurrence_kind, occurrence_start_seconds
  ON toolycity.realtime_trip_instances
  FOR EACH ROW EXECUTE FUNCTION toolycity.guard_realtime_trip_schedule_write();
