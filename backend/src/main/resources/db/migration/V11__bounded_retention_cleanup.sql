ALTER FUNCTION toolycity.ensure_realtime_vehicle_observation_partition(timestamptz)
  RENAME TO ensure_realtime_vehicle_observation_partition_v6;
REVOKE ALL ON FUNCTION
  toolycity.ensure_realtime_vehicle_observation_partition_v6(timestamptz)
FROM PUBLIC, toolycity_app;

CREATE FUNCTION toolycity.ensure_realtime_vehicle_observation_partition(
  p_received_at timestamptz
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
SET TimeZone = 'UTC'
AS $function$
BEGIN
  IF p_received_at IS NULL OR NOT isfinite(p_received_at) THEN
    RAISE EXCEPTION 'invalid realtime observation timestamp'
      USING ERRCODE = '22023';
  END IF;
  RETURN toolycity.ensure_realtime_vehicle_observation_partition_v6(p_received_at);
END
$function$;

ALTER FUNCTION toolycity.cleanup_unmatched_vehicle_observations(timestamptz, integer)
  RENAME TO cleanup_unmatched_vehicle_observations_v7;
REVOKE ALL ON FUNCTION
  toolycity.cleanup_unmatched_vehicle_observations_v7(timestamptz, integer)
FROM PUBLIC, toolycity_app;

CREATE FUNCTION toolycity.cleanup_unmatched_vehicle_observations(
  p_cutoff timestamptz,
  p_limit integer
) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
BEGIN
  IF p_cutoff IS NULL OR NOT isfinite(p_cutoff)
    OR p_cutoff > statement_timestamp()
    OR p_limit IS NULL OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid realtime retention batch'
      USING ERRCODE = '22023';
  END IF;
  RETURN toolycity.cleanup_unmatched_vehicle_observations_v7(p_cutoff, p_limit);
END
$function$;

ALTER FUNCTION toolycity.cleanup_failed_schedule_attempt_batch(
  timestamptz, timestamptz, timestamptz, integer, integer
) RENAME TO cleanup_failed_schedule_attempt_batch_v7;
REVOKE ALL ON FUNCTION
  toolycity.cleanup_failed_schedule_attempt_batch_v7(
    timestamptz, timestamptz, timestamptz, integer, integer
  )
FROM PUBLIC, toolycity_app;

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
BEGIN
  IF p_now IS NULL OR NOT isfinite(p_now)
    OR p_abandoned_before IS NULL OR NOT isfinite(p_abandoned_before)
    OR p_failed_before IS NULL OR NOT isfinite(p_failed_before)
    OR p_abandoned_before > p_now OR p_failed_before > p_now
    OR p_abandoned_before < p_failed_before
    OR p_abandoned_before < p_now - interval '3650 days'
    OR p_failed_before < p_now - interval '3650 days'
    OR p_max_retained IS NULL OR p_max_retained < 1 OR p_max_retained > 100000
    OR p_limit IS NULL OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid schedule retention batch'
      USING ERRCODE = '22023';
  END IF;
  RETURN QUERY
    SELECT * FROM toolycity.cleanup_failed_schedule_attempt_batch_v7(
      p_now, p_abandoned_before, p_failed_before, p_max_retained, p_limit
    );
END
$function$;

ALTER FUNCTION toolycity.cleanup_schedule_version_batch(
  timestamptz, timestamptz, timestamptz, integer
) RENAME TO cleanup_schedule_version_batch_v7;
REVOKE ALL ON FUNCTION
  toolycity.cleanup_schedule_version_batch_v7(
    timestamptz, timestamptz, timestamptz, integer
  )
FROM PUBLIC, toolycity_app;

CREATE FUNCTION toolycity.cleanup_schedule_version_batch(
  p_now timestamptz,
  p_retired_before timestamptz,
  p_failed_before timestamptz,
  p_limit integer
) RETURNS TABLE(schedule_rows_deleted integer, attempt_rows_deleted integer,
                attempts_deleted integer, versions_marked_deleting integer,
                versions_deleted integer, work_remains boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
BEGIN
  IF p_now IS NULL OR NOT isfinite(p_now)
    OR p_retired_before IS NULL OR NOT isfinite(p_retired_before)
    OR p_failed_before IS NULL OR NOT isfinite(p_failed_before)
    OR p_retired_before > p_now OR p_failed_before > p_now
    OR p_retired_before > p_failed_before
    OR p_retired_before < p_now - interval '3650 days'
    OR p_failed_before < p_now - interval '3650 days'
    OR p_limit IS NULL OR p_limit < 1 OR p_limit > 10000
  THEN
    RAISE EXCEPTION 'invalid schedule retention batch'
      USING ERRCODE = '22023';
  END IF;
  RETURN QUERY
    SELECT * FROM toolycity.cleanup_schedule_version_batch_v7(
      p_now, p_retired_before, p_failed_before, p_limit
    );
END
$function$;

CREATE OR REPLACE FUNCTION toolycity.guard_schedule_stage_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  attempt_state text;
  attempt_phase text;
  attempt_identity bytea;
  content_state text;
  content_identity bytea;
BEGIN
  SELECT attempt.state, attempt.phase, attempt.content_identity,
         version.visibility_state, version.content_identity
  INTO attempt_state, attempt_phase, attempt_identity,
       content_state, content_identity
  FROM toolycity.schedule_import_attempt AS attempt
  LEFT JOIN toolycity.schedule_version AS version
    ON version.provider_id = attempt.provider_id
   AND version.dataset_id = attempt.dataset_id
   AND version.version_id = attempt.content_version_id
  WHERE attempt.attempt_id = COALESCE(NEW.attempt_id, OLD.attempt_id)
  FOR UPDATE OF attempt;

  IF TG_OP = 'DELETE' THEN
    IF attempt_state = 'failed'
      OR (attempt_state IN ('ready', 'active', 'superseded')
        AND content_state = 'deleting')
      OR (attempt_state IN ('ready', 'active', 'superseded')
        AND attempt_phase = 'complete'
        AND content_state IN ('ready', 'active', 'superseded')
        AND attempt_identity IS NOT NULL
        AND attempt_identity = content_identity)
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

CREATE FUNCTION toolycity.cleanup_completed_schedule_staging_batch(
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
    AND attempt.content_identity = version.content_identity
    AND version.visibility_state IN ('ready', 'active', 'superseded')
    AND (
      EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_agency row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_operator row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_route row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop_area row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_shape row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_shape_point row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_trip row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop_time row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_frequency row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_record_identity row WHERE row.attempt_id = attempt.attempt_id)
      OR EXISTS (SELECT 1 FROM toolycity.schedule_import_materialization row WHERE row.attempt_id = attempt.attempt_id)
    )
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
        AND attempt.completed_at <= p_completed_before
        AND attempt.content_identity = version.content_identity
        AND version.visibility_state IN ('ready', 'active', 'superseded')
        AND (
          EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_agency row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_operator row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_route row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop_area row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_shape row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_shape_point row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_trip row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_stop_time row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_staged_frequency row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_record_identity row WHERE row.attempt_id = attempt.attempt_id)
          OR EXISTS (SELECT 1 FROM toolycity.schedule_import_materialization row WHERE row.attempt_id = attempt.attempt_id)
        )
    ) INTO work_remains;
    RETURN NEXT;
    RETURN;
  END IF;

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

  SELECT EXISTS (
    SELECT 1 FROM toolycity.schedule_import_staged_agency row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_operator row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_route row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_area row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_shape_point row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_trip row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_stop_time row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_staged_frequency row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_record_identity row WHERE row.attempt_id = target_id
    UNION ALL SELECT 1 FROM toolycity.schedule_import_materialization row WHERE row.attempt_id = target_id
  ) INTO work_remains;
  RETURN NEXT;
END
$function$;

CREATE FUNCTION toolycity.cleanup_empty_realtime_partition_batch(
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

  FOR candidate IN
    SELECT child.relname
    FROM pg_catalog.pg_inherits AS inheritance
    JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
    WHERE inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
      AND child.relname ~ '^realtime_vehicle_observations_[0-9]{8}$'
    ORDER BY child.relname
    LIMIT p_limit
  LOOP
    partition_name := candidate.relname;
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
      work_remains := true;
      RETURN NEXT;
      RETURN;
    END IF;

    BEGIN
      LOCK TABLE toolycity.realtime_vehicle_observations
        IN ACCESS EXCLUSIVE MODE NOWAIT;
    EXCEPTION WHEN lock_not_available THEN
      work_remains := true;
      RETURN NEXT;
      RETURN;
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
    EXIT WHEN partitions_deleted >= p_limit;
  END LOOP;

  work_remains := partitions_deleted >= p_limit;
  RETURN NEXT;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.ensure_realtime_vehicle_observation_partition(timestamptz),
  toolycity.cleanup_unmatched_vehicle_observations(timestamptz, integer),
  toolycity.cleanup_failed_schedule_attempt_batch(timestamptz, timestamptz, timestamptz, integer, integer),
  toolycity.cleanup_schedule_version_batch(timestamptz, timestamptz, timestamptz, integer),
  toolycity.cleanup_completed_schedule_staging_batch(timestamptz, timestamptz, integer),
  toolycity.cleanup_empty_realtime_partition_batch(timestamptz, integer)
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.ensure_realtime_vehicle_observation_partition(timestamptz),
  toolycity.cleanup_unmatched_vehicle_observations(timestamptz, integer),
  toolycity.cleanup_failed_schedule_attempt_batch(timestamptz, timestamptz, timestamptz, integer, integer),
  toolycity.cleanup_schedule_version_batch(timestamptz, timestamptz, timestamptz, integer),
  toolycity.cleanup_completed_schedule_staging_batch(timestamptz, timestamptz, integer),
  toolycity.cleanup_empty_realtime_partition_batch(timestamptz, integer)
TO toolycity_app;
