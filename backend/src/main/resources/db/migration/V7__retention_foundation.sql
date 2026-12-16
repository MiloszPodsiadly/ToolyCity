ALTER TABLE toolycity.schedule_version
  DROP CONSTRAINT schedule_version_visibility_state_check,
  DROP CONSTRAINT schedule_version_activation_fields_ck;

ALTER TABLE toolycity.schedule_version
  ADD CONSTRAINT schedule_version_visibility_state_check
    CHECK (visibility_state IN ('staging', 'ready', 'active', 'superseded', 'failed', 'deleting')),
  ADD CONSTRAINT schedule_version_activation_fields_ck CHECK (
    (activated_for_service_date IS NULL) = (activation_revision IS NULL)
    AND (visibility_state IN ('active', 'superseded')) = (activated_for_service_date IS NOT NULL)
  ),
  ADD COLUMN retired_at timestamptz,
  ADD COLUMN deletion_started_at timestamptz;

UPDATE toolycity.schedule_version AS version
SET retired_at = COALESCE(
  (SELECT max(attempt.updated_at)
   FROM toolycity.schedule_import_attempt AS attempt
   WHERE attempt.content_version_id = version.version_id
     AND attempt.provider_id = version.provider_id
     AND attempt.dataset_id = version.dataset_id
     AND attempt.state IN ('failed', 'superseded')),
  clock_timestamp()
)
WHERE version.visibility_state IN ('failed', 'superseded');

ALTER TABLE toolycity.schedule_import_attempt
  ADD COLUMN cleanup_started_at timestamptz;

CREATE INDEX schedule_import_attempt_failed_retention_ix
  ON toolycity.schedule_import_attempt (updated_at, attempt_id)
  WHERE state = 'failed';
CREATE INDEX schedule_import_attempt_staging_retention_ix
  ON toolycity.schedule_import_attempt (updated_at, attempt_id)
  WHERE state = 'staging';
CREATE INDEX schedule_version_retention_ix
  ON toolycity.schedule_version (retired_at, provider_id, dataset_id, version_id)
  WHERE visibility_state IN ('ready', 'superseded', 'failed', 'deleting');
CREATE INDEX schedule_import_attempt_content_version_ix
  ON toolycity.schedule_import_attempt
    (provider_id, dataset_id, content_version_id, updated_at, attempt_id)
  WHERE content_version_id IS NOT NULL;

CREATE OR REPLACE FUNCTION toolycity.guard_schedule_content_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, toolycity AS $$
DECLARE
  version_state text;
BEGIN
  SELECT visibility_state INTO version_state
  FROM toolycity.schedule_version
  WHERE provider_id = COALESCE(NEW.provider_id, OLD.provider_id)
    AND dataset_id = COALESCE(NEW.dataset_id, OLD.dataset_id)
    AND version_id = COALESCE(NEW.version_id, OLD.version_id)
  FOR UPDATE;

  IF TG_OP = 'DELETE' THEN
    IF version_state = 'deleting' THEN
      RETURN OLD;
    END IF;
    RAISE EXCEPTION 'schedule content rows can only be removed by retention'
      USING ERRCODE = '23503';
  END IF;

  IF version_state IS DISTINCT FROM 'staging' THEN
    RAISE EXCEPTION 'schedule version is immutable outside staging'
      USING ERRCODE = '23503';
  END IF;
  IF TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'schedule content rows are append-only during staging'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION toolycity.guard_schedule_stage_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, toolycity AS $$
DECLARE
  attempt_state text;
  content_state text;
BEGIN
  SELECT attempt.state, version.visibility_state
  INTO attempt_state, content_state
  FROM toolycity.schedule_import_attempt AS attempt
  LEFT JOIN toolycity.schedule_version AS version
    ON version.provider_id = attempt.provider_id
   AND version.dataset_id = attempt.dataset_id
   AND version.version_id = attempt.content_version_id
  WHERE attempt.attempt_id = COALESCE(NEW.attempt_id, OLD.attempt_id)
  FOR UPDATE OF attempt;

  IF TG_OP = 'DELETE' THEN
    IF attempt_state = 'failed'
      OR (attempt_state IN ('ready', 'active', 'superseded') AND content_state = 'deleting')
    THEN
      RETURN OLD;
    END IF;
    RAISE EXCEPTION 'schedule import rows can only be removed by retention'
      USING ERRCODE = '23503';
  END IF;

  IF attempt_state IS DISTINCT FROM 'staging' THEN
    RAISE EXCEPTION 'schedule import attempt is not staging'
      USING ERRCODE = '23503';
  END IF;
  IF TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'schedule import staging rows are append-only'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END;
$$;

CREATE FUNCTION toolycity.guard_realtime_trip_schedule_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, toolycity AS $$
DECLARE
  version_state text;
BEGIN
  SELECT visibility_state INTO version_state
  FROM toolycity.schedule_version
  WHERE provider_id = NEW.provider_id
    AND dataset_id = NEW.dataset_id
    AND version_id = NEW.version_id
  FOR SHARE;

  IF version_state IS NULL OR version_state NOT IN ('ready', 'active', 'superseded') THEN
    RAISE EXCEPTION 'trip instance schedule is unavailable'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER realtime_trip_instances_schedule_guard
  BEFORE INSERT OR UPDATE OF provider_id, dataset_id, version_id, trip_id
  ON toolycity.realtime_trip_instances
  FOR EACH ROW EXECUTE FUNCTION toolycity.guard_realtime_trip_schedule_write();

CREATE FUNCTION toolycity.cleanup_unmatched_vehicle_observations(
  p_cutoff timestamptz,
  p_limit integer
) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  deleted_count integer;
BEGIN
  IF p_cutoff IS NULL OR p_limit IS NULL OR p_limit < 1 OR p_limit > 10000 THEN
    RAISE EXCEPTION 'invalid realtime retention batch';
  END IF;

  WITH candidates AS (
    SELECT observation.received_at, observation.observation_id
    FROM toolycity.realtime_vehicle_observations AS observation
    WHERE observation.received_at < p_cutoff
      AND observation.trip_instance_id IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        WHERE (latest.position_received_at, latest.position_observation_id) =
              (observation.received_at, observation.observation_id)
           OR (latest.status_received_at, latest.status_observation_id) =
              (observation.received_at, observation.observation_id)
      )
    ORDER BY observation.received_at, observation.observation_id
    LIMIT p_limit
    FOR UPDATE OF observation SKIP LOCKED
  )
  DELETE FROM toolycity.realtime_vehicle_observations AS observation
  USING candidates
  WHERE observation.received_at = candidates.received_at
    AND observation.observation_id = candidates.observation_id
    AND observation.received_at < p_cutoff
    AND observation.trip_instance_id IS NULL;

  GET DIAGNOSTICS deleted_count = ROW_COUNT;
  RETURN deleted_count;
END
$function$;

CREATE FUNCTION toolycity.cleanup_failed_schedule_attempt_batch(
  p_now timestamptz,
  p_abandoned_before timestamptz,
  p_failed_before timestamptz,
  p_max_retained integer,
  p_limit integer
) RETURNS TABLE(rows_deleted integer, attempts_deleted integer,
                abandoned_marked integer, work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  target_id uuid;
  target_state text;
  remaining_rows integer;
  affected integer;
  table_name text;
  order_columns text;
  terminal_count bigint;
BEGIN
  rows_deleted := 0;
  attempts_deleted := 0;
  abandoned_marked := 0;
  work_remains := false;
  IF p_now IS NULL OR p_abandoned_before IS NULL OR p_failed_before IS NULL
    OR p_max_retained < 1 OR p_max_retained > 100000
    OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid schedule retention batch';
  END IF;

  SELECT attempt.attempt_id, attempt.state
  INTO target_id, target_state
  FROM toolycity.schedule_import_attempt AS attempt
  WHERE (
      (attempt.state = 'staging' AND attempt.updated_at <= p_abandoned_before)
      OR (attempt.state = 'failed' AND (
        attempt.cleanup_started_at IS NOT NULL
        OR (attempt.content_version_id IS NULL AND attempt.updated_at <= p_failed_before)
        OR (attempt.content_version_id IS NULL AND (SELECT count(*)
            FROM toolycity.schedule_import_attempt AS newer
            WHERE newer.state = 'failed'
              AND (newer.updated_at, newer.attempt_id) >
                  (attempt.updated_at, attempt.attempt_id)) >= p_max_retained)
      ))
    )
    AND pg_try_advisory_xact_lock(
      hashtextextended('toolycity:schedule-import:' || attempt.attempt_id::text, 0)
    )
  ORDER BY attempt.cleanup_started_at NULLS FIRST, attempt.updated_at, attempt.attempt_id
  LIMIT 1
  FOR UPDATE OF attempt SKIP LOCKED;

  IF target_id IS NULL THEN
    SELECT count(*) INTO terminal_count
    FROM toolycity.schedule_import_attempt AS attempt
    WHERE (
        (attempt.state = 'staging' AND attempt.updated_at <= p_abandoned_before)
        OR (attempt.state = 'failed' AND (
          attempt.cleanup_started_at IS NOT NULL
          OR (attempt.content_version_id IS NULL AND attempt.updated_at <= p_failed_before)
          OR (attempt.content_version_id IS NULL AND (SELECT count(*)
              FROM toolycity.schedule_import_attempt AS newer
              WHERE newer.state = 'failed'
                AND (newer.updated_at, newer.attempt_id) >
                    (attempt.updated_at, attempt.attempt_id)) >= p_max_retained)
        ))
      );
    work_remains := terminal_count > 0;
    RETURN NEXT;
    RETURN;
  END IF;

  IF target_state = 'staging' THEN
    UPDATE toolycity.schedule_import_attempt AS attempt
    SET state = 'failed', failure_code = 'interrupted',
        cleanup_started_at = p_now, updated_at = p_now
    WHERE attempt.attempt_id = target_id AND attempt.state = 'staging';
    GET DIAGNOSTICS abandoned_marked = ROW_COUNT;

    UPDATE toolycity.schedule_version AS version
    SET visibility_state = 'failed', retired_at = p_now
    WHERE version.materializing_attempt_id = target_id
      AND version.visibility_state = 'staging';
  ELSIF EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = target_id AND attempt.cleanup_started_at IS NULL
  ) THEN
    UPDATE toolycity.schedule_import_attempt AS attempt
    SET cleanup_started_at = p_now
    WHERE attempt.attempt_id = target_id AND attempt.state = 'failed';
  END IF;

  remaining_rows := p_limit;
  FOR table_name, order_columns IN
    SELECT item.table_name, item.order_columns
    FROM (VALUES
      ('schedule_import_staged_agency', 'row_id'),
      ('schedule_import_staged_operator', 'row_id'),
      ('schedule_import_staged_route', 'row_id'),
      ('schedule_import_staged_stop_area', 'row_id'),
      ('schedule_import_staged_stop', 'row_id'),
      ('schedule_import_staged_calendar', 'row_id'),
      ('schedule_import_staged_calendar_weekly', 'row_id'),
      ('schedule_import_staged_calendar_exception', 'row_id'),
      ('schedule_import_staged_shape', 'row_id'),
      ('schedule_import_staged_shape_point', 'row_id'),
      ('schedule_import_staged_trip', 'row_id'),
      ('schedule_import_staged_stop_time', 'row_id'),
      ('schedule_import_staged_frequency', 'row_id'),
      ('schedule_import_record_identity', 'record_kind, source_id'),
      ('schedule_import_materialization', 'table_name')
    ) AS item(table_name, order_columns)
  LOOP
    EXIT WHEN remaining_rows = 0;
    EXECUTE format(
      'WITH victims AS (SELECT ctid FROM toolycity.%I WHERE attempt_id = $1 ORDER BY %s LIMIT $2 FOR UPDATE SKIP LOCKED) DELETE FROM toolycity.%I AS target USING victims WHERE target.ctid = victims.ctid',
      table_name, order_columns, table_name
    ) USING target_id, remaining_rows;
    GET DIAGNOSTICS affected = ROW_COUNT;
    rows_deleted := rows_deleted + affected;
    remaining_rows := remaining_rows - affected;
  END LOOP;

  IF remaining_rows > 0 AND NOT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_staged_agency WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_operator WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_route WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_area WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape_point WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_trip WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_time WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_frequency WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_record_identity WHERE attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_materialization WHERE attempt_id = target_id
  ) THEN
    UPDATE toolycity.schedule_version AS version
    SET materializing_attempt_id = NULL
    WHERE version.materializing_attempt_id = target_id
      AND version.visibility_state = 'failed';
    DELETE FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = target_id
      AND attempt.state = 'failed'
      AND attempt.content_version_id IS NULL;
    GET DIAGNOSTICS attempts_deleted = ROW_COUNT;
    UPDATE toolycity.schedule_import_attempt AS attempt
    SET cleanup_started_at = NULL
    WHERE attempt.attempt_id = target_id
      AND attempt.state = 'failed'
      AND attempt.content_version_id IS NOT NULL;
  END IF;

  SELECT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE (
        (attempt.state = 'staging' AND attempt.updated_at <= p_abandoned_before)
        OR (attempt.state = 'failed' AND (
          attempt.cleanup_started_at IS NOT NULL
          OR (attempt.content_version_id IS NULL AND attempt.updated_at <= p_failed_before)
          OR (attempt.content_version_id IS NULL AND (
            SELECT count(*)
            FROM toolycity.schedule_import_attempt AS newer
            WHERE newer.state = 'failed'
              AND (newer.updated_at, newer.attempt_id) >
                  (attempt.updated_at, attempt.attempt_id)
          ) >= p_max_retained)
        ))
      )
  ) INTO work_remains;
  RETURN NEXT;
END
$function$;

CREATE FUNCTION toolycity.cleanup_schedule_version_batch(
  p_now timestamptz,
  p_retired_before timestamptz,
  p_failed_before timestamptz,
  p_limit integer
) RETURNS TABLE(schedule_rows_deleted integer, attempt_rows_deleted integer,
                attempts_deleted integer,
                versions_marked_deleting integer, versions_deleted integer,
                work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  v_provider text;
  v_dataset text;
  v_version_id text;
  v_version_state text;
  v_remaining_rows integer;
  v_affected integer;
  v_table_name text;
  v_order_columns text;
  v_attempt_id uuid;
  v_has_active_attempt boolean;
  v_has_trip_references boolean;
BEGIN
  schedule_rows_deleted := 0;
  attempt_rows_deleted := 0;
  attempts_deleted := 0;
  versions_marked_deleting := 0;
  versions_deleted := 0;
  work_remains := false;
  IF p_now IS NULL OR p_retired_before IS NULL OR p_failed_before IS NULL
    OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid schedule version retention batch';
  END IF;

  SELECT control.provider_id, control.dataset_id, version.version_id
  INTO v_provider, v_dataset, v_version_id
  FROM toolycity.schedule_dataset_control AS control
  JOIN toolycity.schedule_version AS version
    ON version.provider_id = control.provider_id
   AND version.dataset_id = control.dataset_id
  WHERE control.active_version_id IS DISTINCT FROM version.version_id
    AND (
      version.visibility_state = 'deleting'
      OR (version.visibility_state = 'failed' AND version.retired_at <= p_failed_before)
      OR (version.visibility_state = 'superseded'
        AND version.retired_at <= p_retired_before
        AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date)
      OR (version.visibility_state = 'ready'
        AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date
        AND COALESCE(version.retired_at, (
          SELECT max(attempt.completed_at)
          FROM toolycity.schedule_import_attempt AS attempt
          WHERE attempt.provider_id = version.provider_id
            AND attempt.dataset_id = version.dataset_id
            AND attempt.content_version_id = version.version_id
        )) <= p_retired_before)
    )
    AND NOT EXISTS (
      SELECT 1 FROM toolycity.realtime_trip_instances AS instance
      WHERE instance.provider_id = version.provider_id
        AND instance.dataset_id = version.dataset_id
        AND instance.version_id = version.version_id
    )
  ORDER BY (version.visibility_state = 'deleting') DESC,
           version.retired_at, control.provider_id, control.dataset_id,
           version.version_id
  LIMIT 1
  FOR UPDATE OF control SKIP LOCKED;

  IF v_version_id IS NULL THEN
    SELECT EXISTS (
      SELECT 1 FROM toolycity.schedule_version AS version
      WHERE version.visibility_state = 'deleting'
         OR (version.visibility_state = 'failed' AND version.retired_at <= p_failed_before)
         OR (version.visibility_state = 'superseded'
           AND version.retired_at <= p_retired_before
           AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date)
         OR (version.visibility_state = 'ready'
           AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date
           AND COALESCE(version.retired_at, (
             SELECT max(attempt.completed_at)
             FROM toolycity.schedule_import_attempt AS attempt
             WHERE attempt.provider_id = version.provider_id
               AND attempt.dataset_id = version.dataset_id
               AND attempt.content_version_id = version.version_id
           )) <= p_retired_before)
    ) INTO work_remains;
    RETURN NEXT;
    RETURN;
  END IF;

  SELECT current_version.visibility_state
  INTO v_version_state
  FROM toolycity.schedule_version AS current_version
  WHERE current_version.provider_id = v_provider
    AND current_version.dataset_id = v_dataset
    AND current_version.version_id = v_version_id
  FOR UPDATE;

  SELECT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.content_version_id = v_version_id
      AND attempt.provider_id = v_provider
      AND attempt.dataset_id = v_dataset
      AND NOT pg_try_advisory_xact_lock(
        hashtextextended('toolycity:schedule-import:' || attempt.attempt_id::text, 0)
      )
  ) INTO v_has_active_attempt;

  SELECT EXISTS (
    SELECT 1 FROM toolycity.realtime_trip_instances AS instance
    WHERE instance.provider_id = v_provider
      AND instance.dataset_id = v_dataset
      AND instance.version_id = v_version_id
  ) INTO v_has_trip_references;

  IF v_has_active_attempt OR v_has_trip_references THEN
    work_remains := true;
    RETURN NEXT;
    RETURN;
  END IF;

  IF v_version_state <> 'deleting' THEN
    UPDATE toolycity.schedule_version AS version
    SET visibility_state = 'deleting', deletion_started_at = COALESCE(version.deletion_started_at, p_now),
        retired_at = COALESCE(version.retired_at, (
          SELECT max(attempt.completed_at)
          FROM toolycity.schedule_import_attempt AS attempt
          WHERE attempt.provider_id = version.provider_id
            AND attempt.dataset_id = version.dataset_id
            AND attempt.content_version_id = version.version_id
        ), p_now),
        materializing_attempt_id = NULL,
        activated_for_service_date = NULL, activation_revision = NULL
    WHERE version.provider_id = v_provider
      AND version.dataset_id = v_dataset
      AND version.version_id = v_version_id
      AND version.visibility_state = v_version_state;
    GET DIAGNOSTICS versions_marked_deleting = ROW_COUNT;
  END IF;

  v_remaining_rows := p_limit;
  FOR v_table_name, v_order_columns IN
    SELECT item.table_name, item.order_columns
    FROM (VALUES
      ('schedule_stop_time', 'trip_id, sequence'),
      ('schedule_frequency_window', 'trip_id, window_sequence'),
      ('schedule_trip', 'trip_id'),
      ('schedule_shape_point', 'shape_id, sequence'),
      ('schedule_route_shape', 'shape_id'),
      ('schedule_calendar_weekly', 'service_id'),
      ('schedule_calendar_exception', 'service_id, service_date'),
      ('schedule_stop', 'stop_id'),
      ('schedule_stop_area', 'stop_area_id'),
      ('schedule_route', 'route_id'),
      ('schedule_service_calendar', 'service_id'),
      ('schedule_agency', 'agency_id'),
      ('schedule_operator', 'operator_id')
    ) AS item(table_name, order_columns)
  LOOP
    EXIT WHEN v_remaining_rows = 0;
    EXECUTE format(
      'WITH victims AS (SELECT ctid FROM toolycity.%I WHERE provider_id = $1 AND dataset_id = $2 AND version_id = $3 ORDER BY %s LIMIT $4 FOR UPDATE SKIP LOCKED) DELETE FROM toolycity.%I AS target USING victims WHERE target.ctid = victims.ctid',
      v_table_name, v_order_columns, v_table_name
    ) USING v_provider, v_dataset, v_version_id, v_remaining_rows;
    GET DIAGNOSTICS v_affected = ROW_COUNT;
    schedule_rows_deleted := schedule_rows_deleted + v_affected;
    v_remaining_rows := v_remaining_rows - v_affected;
  END LOOP;

  FOR v_table_name, v_order_columns IN
    SELECT item.table_name, item.order_columns
    FROM (VALUES
      ('schedule_import_staged_agency', 'row_id'),
      ('schedule_import_staged_operator', 'row_id'),
      ('schedule_import_staged_route', 'row_id'),
      ('schedule_import_staged_stop_area', 'row_id'),
      ('schedule_import_staged_stop', 'row_id'),
      ('schedule_import_staged_calendar', 'row_id'),
      ('schedule_import_staged_calendar_weekly', 'row_id'),
      ('schedule_import_staged_calendar_exception', 'row_id'),
      ('schedule_import_staged_shape', 'row_id'),
      ('schedule_import_staged_shape_point', 'row_id'),
      ('schedule_import_staged_trip', 'row_id'),
      ('schedule_import_staged_stop_time', 'row_id'),
      ('schedule_import_staged_frequency', 'row_id'),
      ('schedule_import_record_identity', 'attempt_id, record_kind, source_id'),
      ('schedule_import_materialization', 'attempt_id, table_name')
    ) AS item(table_name, order_columns)
  LOOP
    EXIT WHEN v_remaining_rows = 0;
    EXECUTE format(
      'WITH victims AS (SELECT ctid FROM toolycity.%I WHERE attempt_id IN (SELECT attempt_id FROM toolycity.schedule_import_attempt WHERE provider_id = $1 AND dataset_id = $2 AND content_version_id = $3) ORDER BY %s LIMIT $4 FOR UPDATE SKIP LOCKED) DELETE FROM toolycity.%I AS target USING victims WHERE target.ctid = victims.ctid',
      v_table_name, v_order_columns, v_table_name
    ) USING v_provider, v_dataset, v_version_id, v_remaining_rows;
    GET DIAGNOSTICS v_affected = ROW_COUNT;
    attempt_rows_deleted := attempt_rows_deleted + v_affected;
    v_remaining_rows := v_remaining_rows - v_affected;
  END LOOP;

  IF v_remaining_rows > 0 THEN
    UPDATE toolycity.schedule_version AS failed_request
    SET materializing_attempt_id = NULL
    WHERE failed_request.materializing_attempt_id IN (
      SELECT attempt.attempt_id FROM toolycity.schedule_import_attempt AS attempt
      WHERE attempt.provider_id = v_provider AND attempt.dataset_id = v_dataset
        AND attempt.content_version_id = v_version_id
    )
      AND failed_request.visibility_state = 'failed';

    FOR v_attempt_id IN
      SELECT attempt.attempt_id
      FROM toolycity.schedule_import_attempt AS attempt
      WHERE attempt.provider_id = v_provider AND attempt.dataset_id = v_dataset
        AND attempt.content_version_id = v_version_id
        AND NOT EXISTS (
          SELECT 1 FROM toolycity.schedule_import_staged_agency row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_operator row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_route row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_area row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape_point row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_trip row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_time row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_frequency row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_record_identity row WHERE row.attempt_id = attempt.attempt_id
          UNION ALL SELECT 1 FROM toolycity.schedule_import_materialization row WHERE row.attempt_id = attempt.attempt_id
        )
      ORDER BY attempt.updated_at, attempt.attempt_id
      LIMIT v_remaining_rows
      FOR UPDATE OF attempt SKIP LOCKED
    LOOP
      DELETE FROM toolycity.schedule_import_attempt AS attempt
      WHERE attempt.attempt_id = v_attempt_id
        AND attempt.provider_id = v_provider AND attempt.dataset_id = v_dataset
        AND attempt.content_version_id = v_version_id;
      GET DIAGNOSTICS v_affected = ROW_COUNT;
      attempts_deleted := attempts_deleted + v_affected;
      attempt_rows_deleted := attempt_rows_deleted + v_affected;
      v_remaining_rows := v_remaining_rows - v_affected;
      EXIT WHEN v_remaining_rows = 0;
    END LOOP;
  END IF;

  IF v_remaining_rows > 0
    AND NOT EXISTS (
      SELECT 1 FROM toolycity.schedule_stop_time AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_frequency_window AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_trip AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_shape_point AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_route_shape AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_calendar_weekly AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_calendar_exception AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_stop AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_stop_area AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_route AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_service_calendar AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_agency AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_operator AS row WHERE row.provider_id = v_provider AND row.dataset_id = v_dataset AND row.version_id = v_version_id
      UNION ALL SELECT 1 FROM toolycity.schedule_import_attempt AS attempt WHERE attempt.provider_id = v_provider AND attempt.dataset_id = v_dataset AND attempt.content_version_id = v_version_id
    )
  THEN
    DELETE FROM toolycity.schedule_version AS version
    WHERE version.provider_id = v_provider
      AND version.dataset_id = v_dataset
      AND version.version_id = v_version_id
      AND version.visibility_state = 'deleting'
      AND NOT EXISTS (
        SELECT 1 FROM toolycity.schedule_dataset_control AS control
        WHERE control.provider_id = v_provider AND control.dataset_id = v_dataset
          AND control.active_version_id = v_version_id
      );
    GET DIAGNOSTICS versions_deleted = ROW_COUNT;
  END IF;

  SELECT EXISTS (
    SELECT 1 FROM toolycity.schedule_version AS version
    WHERE version.visibility_state = 'deleting'
       OR (version.visibility_state = 'failed' AND version.retired_at <= p_failed_before)
       OR (version.visibility_state = 'superseded'
         AND version.retired_at <= p_retired_before
         AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date)
       OR (version.visibility_state = 'ready'
         AND version.effective_end < (p_now AT TIME ZONE 'UTC')::date
         AND COALESCE(version.retired_at, (
           SELECT max(attempt.completed_at)
           FROM toolycity.schedule_import_attempt AS attempt
           WHERE attempt.provider_id = version.provider_id
             AND attempt.dataset_id = version.dataset_id
             AND attempt.content_version_id = version.version_id
         )) <= p_retired_before)
  ) INTO work_remains;
  RETURN NEXT;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.cleanup_unmatched_vehicle_observations(timestamptz, integer),
  toolycity.cleanup_failed_schedule_attempt_batch(timestamptz, timestamptz, timestamptz, integer, integer),
  toolycity.cleanup_schedule_version_batch(timestamptz, timestamptz, timestamptz, integer),
  toolycity.guard_realtime_trip_schedule_write()
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.cleanup_unmatched_vehicle_observations(timestamptz, integer),
  toolycity.cleanup_failed_schedule_attempt_batch(timestamptz, timestamptz, timestamptz, integer, integer),
  toolycity.cleanup_schedule_version_batch(timestamptz, timestamptz, timestamptz, integer)
TO toolycity_app;

GRANT UPDATE (retired_at)
  ON TABLE toolycity.schedule_version TO toolycity_app;
