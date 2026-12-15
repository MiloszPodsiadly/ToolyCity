CREATE TABLE toolycity.realtime_partition_retention_cursor (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  last_partition_name text COLLATE "C",
  sweep_complete boolean NOT NULL DEFAULT false
);

INSERT INTO toolycity.realtime_partition_retention_cursor (singleton)
VALUES (true);

REVOKE ALL ON TABLE toolycity.realtime_partition_retention_cursor
FROM PUBLIC, toolycity_app;

ALTER TABLE toolycity.schedule_import_attempt
  ADD COLUMN staging_materialization_completed_at timestamptz;

UPDATE toolycity.schedule_import_attempt AS attempt
SET staging_materialization_completed_at = attempt.completed_at
FROM toolycity.schedule_version AS version
WHERE attempt.admission_purpose = 'controlled_validation'
  AND attempt.phase = 'complete'
  AND attempt.state IN ('ready', 'active', 'superseded')
  AND attempt.completed_at IS NOT NULL
  AND attempt.content_identity IS NOT NULL
  AND attempt.content_version_id = version.version_id
  AND attempt.provider_id = version.provider_id
  AND attempt.dataset_id = version.dataset_id
  AND version.content_identity IS NULL
  AND version.materializing_attempt_id = attempt.attempt_id
  AND (SELECT count(*)
       FROM toolycity.schedule_import_materialization AS materialization
       WHERE materialization.attempt_id = attempt.attempt_id
         AND materialization.table_name IN (
           'agency', 'operator', 'route', 'stop_area', 'stop',
           'calendar', 'calendar_weekly', 'calendar_exception',
           'shape', 'shape_point', 'trip', 'stop_time', 'frequency'
         )) = 13;

CREATE FUNCTION toolycity.completed_schedule_staging_has_rows(
  p_attempt_id uuid
) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
  SELECT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_staged_agency row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_operator row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_route row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_area row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape_point row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_trip row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_time row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_frequency row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_record_identity row WHERE row.attempt_id = p_attempt_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_materialization row WHERE row.attempt_id = p_attempt_id
  );
$function$;

CREATE FUNCTION toolycity.completed_schedule_staging_has_durable_proof(
  p_attempt_id uuid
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
    WHERE attempt.attempt_id = p_attempt_id
      AND attempt.phase = 'complete'
      AND attempt.state IN ('ready', 'active', 'superseded')
      AND attempt.completed_at IS NOT NULL
      AND attempt.content_identity IS NOT NULL
      AND (
        (version.content_identity IS NOT NULL
          AND attempt.content_identity = version.content_identity)
        OR
        (attempt.admission_purpose = 'controlled_validation'
          AND version.content_identity IS NULL
          AND version.materializing_attempt_id = attempt.attempt_id
          AND (attempt.staging_materialization_completed_at IS NOT NULL
            OR (SELECT count(*)
                FROM toolycity.schedule_import_materialization AS materialization
                WHERE materialization.attempt_id = attempt.attempt_id
                  AND materialization.table_name IN (
                    'agency', 'operator', 'route', 'stop_area', 'stop',
                    'calendar', 'calendar_weekly', 'calendar_exception',
                    'shape', 'shape_point', 'trip', 'stop_time', 'frequency'
                  )) = 13))
      )
  );
$function$;

REVOKE ALL ON FUNCTION
  toolycity.completed_schedule_staging_has_rows(uuid),
  toolycity.completed_schedule_staging_has_durable_proof(uuid)
FROM PUBLIC, toolycity_app;

CREATE OR REPLACE FUNCTION toolycity.guard_schedule_stage_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  v_attempt_id uuid;
  attempt_state text;
  attempt_phase text;
  content_state text;
BEGIN
  v_attempt_id := COALESCE(NEW.attempt_id, OLD.attempt_id);
  SELECT attempt.state, attempt.phase, version.visibility_state
  INTO attempt_state, attempt_phase, content_state
  FROM toolycity.schedule_import_attempt AS attempt
  LEFT JOIN toolycity.schedule_version AS version
    ON version.provider_id = attempt.provider_id
   AND version.dataset_id = attempt.dataset_id
   AND version.version_id = attempt.content_version_id
  WHERE attempt.attempt_id = v_attempt_id
  FOR UPDATE OF attempt;

  IF TG_OP = 'DELETE' THEN
    IF attempt_state = 'failed'
      OR (attempt_state IN ('ready', 'active', 'superseded')
        AND content_state = 'deleting')
      OR (attempt_state IN ('ready', 'active', 'superseded')
        AND attempt_phase = 'complete'
        AND content_state IN ('ready', 'active', 'superseded')
        AND toolycity.completed_schedule_staging_has_durable_proof(v_attempt_id))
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
END
$function$;

CREATE OR REPLACE FUNCTION toolycity.cleanup_completed_schedule_staging_batch(
  p_now timestamptz,
  p_completed_before timestamptz,
  p_limit integer
) RETURNS TABLE(rows_deleted integer, work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  target_id uuid;
  remaining_rows integer;
  affected integer;
  table_name text;
  order_columns text;
BEGIN
  rows_deleted := 0;
  work_remains := false;
  IF p_now IS NULL OR NOT isfinite(p_now)
    OR p_completed_before IS NULL OR NOT isfinite(p_completed_before)
    OR p_completed_before > p_now
    OR p_completed_before < p_now - interval '3650 days'
    OR p_limit IS NULL OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid completed staging cleanup batch'
      USING ERRCODE = '22023';
  END IF;

  SELECT attempt.attempt_id
  INTO target_id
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
    AND pg_try_advisory_xact_lock(
      hashtextextended('toolycity:schedule-import:' || attempt.attempt_id::text, 0)
    )
  ORDER BY attempt.completed_at, attempt.attempt_id
  LIMIT 1
  FOR UPDATE OF attempt SKIP LOCKED;

  IF target_id IS NULL THEN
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
    ) INTO work_remains;
    RETURN NEXT;
    RETURN;
  END IF;

  UPDATE toolycity.schedule_import_attempt AS attempt
  SET staging_materialization_completed_at = COALESCE(
    attempt.staging_materialization_completed_at,
    p_now
  )
  WHERE attempt.attempt_id = target_id
    AND attempt.admission_purpose = 'controlled_validation'
    AND EXISTS (
      SELECT 1 FROM toolycity.schedule_version AS version
      WHERE version.provider_id = attempt.provider_id
        AND version.dataset_id = attempt.dataset_id
        AND version.version_id = attempt.content_version_id
        AND version.content_identity IS NULL
        AND version.materializing_attempt_id = attempt.attempt_id
    );

  remaining_rows := p_limit;
  FOR table_name, order_columns IN
    SELECT item.table_name, item.order_columns
    FROM (VALUES
      ('schedule_import_staged_calendar_weekly', 'row_id'),
      ('schedule_import_staged_calendar_exception', 'row_id'),
      ('schedule_import_staged_shape_point', 'row_id'),
      ('schedule_import_staged_stop_time', 'row_id'),
      ('schedule_import_staged_frequency', 'row_id'),
      ('schedule_import_staged_route', 'row_id'),
      ('schedule_import_staged_stop', 'row_id'),
      ('schedule_import_staged_trip', 'row_id'),
      ('schedule_import_staged_agency', 'row_id'),
      ('schedule_import_staged_operator', 'row_id'),
      ('schedule_import_staged_stop_area', 'row_id'),
      ('schedule_import_staged_calendar', 'row_id'),
      ('schedule_import_staged_shape', 'row_id'),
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

  work_remains := toolycity.completed_schedule_staging_has_rows(target_id);
  RETURN NEXT;
END
$function$;

CREATE OR REPLACE FUNCTION toolycity.cleanup_empty_realtime_partition_batch(
  p_now timestamptz,
  p_limit integer
) RETURNS TABLE(partitions_deleted integer, work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
SET TimeZone = 'UTC'
AS $function$
DECLARE
  candidate record;
  partition_day date;
  partition_name text;
  partition_oid oid;
  bound_text text;
  bounds text[];
  start_at timestamptz;
  end_at timestamptz;
  partition_has_rows boolean;
  lock_acquired boolean;
  cursor_name text;
  prior_cursor_name text;
  cursor_complete boolean;
  lock_deferred boolean := false;
BEGIN
  partitions_deleted := 0;
  work_remains := false;
  IF p_now IS NULL OR NOT isfinite(p_now)
    OR p_now > statement_timestamp() + interval '30 days'
    OR p_limit IS NULL OR p_limit < 1 OR p_limit > 100
  THEN
    RAISE EXCEPTION 'invalid realtime partition cleanup batch'
      USING ERRCODE = '22023';
  END IF;

  SELECT state.last_partition_name, state.sweep_complete
  INTO cursor_name, cursor_complete
  FROM toolycity.realtime_partition_retention_cursor AS state
  WHERE state.singleton
  FOR UPDATE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'realtime retention cursor is unavailable';
  END IF;

  IF cursor_complete THEN
    cursor_name := NULL;
  ELSIF cursor_name IS NOT NULL AND NOT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_inherits AS inheritance
    JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
    WHERE inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
      AND child.relname ~ '^realtime_vehicle_observations_[0-9]{8}$'
      AND child.relname::text COLLATE "C" > cursor_name
  ) THEN
    cursor_name := NULL;
  END IF;

  FOR candidate IN
    SELECT child.relname::text AS relname
    FROM pg_catalog.pg_inherits AS inheritance
    JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
    WHERE inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
      AND child.relname ~ '^realtime_vehicle_observations_[0-9]{8}$'
      AND (cursor_name IS NULL OR child.relname::text COLLATE "C" > cursor_name)
    ORDER BY child.relname::text COLLATE "C"
    LIMIT p_limit
  LOOP
    partition_name := candidate.relname;
    prior_cursor_name := cursor_name;
    cursor_name := partition_name;
    partition_day := to_date(
      substring(partition_name from length('realtime_vehicle_observations_') + 1),
      'YYYYMMDD'
    );
    IF to_char(partition_day, 'YYYYMMDD') <>
       substring(partition_name from length('realtime_vehicle_observations_') + 1)
    THEN
      CONTINUE;
    END IF;
    start_at := partition_day::timestamp AT TIME ZONE 'UTC';
    end_at := (partition_day + 1)::timestamp AT TIME ZONE 'UTC';
    IF end_at > p_now - interval '7 days'
      OR partition_day >= (p_now AT TIME ZONE 'UTC')::date
    THEN
      CONTINUE;
    END IF;

    SELECT pg_try_advisory_xact_lock(
      hashtextextended('toolycity:' || partition_name, 0)
    ) INTO lock_acquired;
    IF NOT lock_acquired THEN
      cursor_name := prior_cursor_name;
      lock_deferred := true;
      EXIT;
    END IF;

    BEGIN
      LOCK TABLE toolycity.realtime_vehicle_observations
        IN ACCESS EXCLUSIVE MODE NOWAIT;
    EXCEPTION WHEN lock_not_available THEN
      cursor_name := prior_cursor_name;
      lock_deferred := true;
      EXIT;
    END;

    partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));
    IF partition_oid IS NULL OR NOT EXISTS (
      SELECT 1 FROM pg_catalog.pg_inherits AS inheritance
      WHERE inheritance.inhrelid = partition_oid
        AND inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
    ) THEN
      CONTINUE;
    END IF;

    SELECT pg_catalog.pg_get_expr(child.relpartbound, child.oid)
    INTO bound_text
    FROM pg_catalog.pg_class AS child
    WHERE child.oid = partition_oid;
    bounds := regexp_match(bound_text, $$FROM\s+\('([^']+)'\)\s+TO\s+\('([^']+)'\)$$);
    IF bounds IS NULL OR bounds[1]::timestamptz <> start_at
      OR bounds[2]::timestamptz <> end_at
    THEN
      CONTINUE;
    END IF;

    EXECUTE format(
      'SELECT EXISTS (SELECT 1 FROM toolycity.%I LIMIT 1)',
      partition_name
    ) INTO partition_has_rows;
    IF partition_has_rows OR EXISTS (
      SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
      WHERE (latest.position_received_at >= start_at AND latest.position_received_at < end_at)
         OR (latest.status_received_at >= start_at AND latest.status_received_at < end_at)
    ) THEN
      CONTINUE;
    END IF;

    EXECUTE format(
      'ALTER TABLE toolycity.realtime_vehicle_observations DETACH PARTITION toolycity.%I',
      partition_name
    );
    EXECUTE format('DROP TABLE toolycity.%I', partition_name);
    partitions_deleted := partitions_deleted + 1;
  END LOOP;

  UPDATE toolycity.realtime_partition_retention_cursor AS state
  SET last_partition_name = cursor_name,
      sweep_complete = false
  WHERE state.singleton;

  IF lock_deferred THEN
    work_remains := true;
  ELSIF cursor_name IS NOT NULL AND EXISTS (
    SELECT 1
    FROM pg_catalog.pg_inherits AS inheritance
    JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
    WHERE inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
      AND child.relname ~ '^realtime_vehicle_observations_[0-9]{8}$'
      AND child.relname::text COLLATE "C" > cursor_name
  ) THEN
    work_remains := true;
  ELSE
    UPDATE toolycity.realtime_partition_retention_cursor AS state
    SET sweep_complete = true
    WHERE state.singleton;
    work_remains := false;
  END IF;
  RETURN NEXT;
END
$function$;
