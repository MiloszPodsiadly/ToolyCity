CREATE OR REPLACE FUNCTION toolycity.ensure_realtime_vehicle_observation_partition(
  p_received_at timestamptz
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
SET TimeZone = 'UTC'
AS $function$
DECLARE
  utc_day date;
  current_utc_day date;
  partition_name text;
  partition_oid oid;
  start_at timestamptz;
  end_at timestamptz;
  advisory_key bigint;
  exclusive_lock_acquired boolean := false;
  shared_lock_acquired boolean := false;
  own_exclusive_lock boolean := false;
  bound_text text;
  bounds text[];
BEGIN
  IF p_received_at IS NULL OR NOT isfinite(p_received_at) THEN
    RAISE EXCEPTION 'invalid realtime observation timestamp'
      USING ERRCODE = '22023';
  END IF;
  IF p_received_at < transaction_timestamp() - interval '7 days'
    OR p_received_at >= transaction_timestamp() + interval '30 days'
  THEN
    RETURN false;
  END IF;

  utc_day := (p_received_at AT TIME ZONE 'UTC')::date;
  current_utc_day := (transaction_timestamp() AT TIME ZONE 'UTC')::date;
  IF utc_day < current_utc_day - 7 OR utc_day > current_utc_day + 30 THEN
    RETURN false;
  END IF;

  partition_name := 'realtime_vehicle_observations_' || to_char(utc_day, 'YYYYMMDD');
  start_at := utc_day::timestamp AT TIME ZONE 'UTC';
  end_at := (utc_day + 1)::timestamp AT TIME ZONE 'UTC';
  advisory_key := hashtextextended('toolycity:' || partition_name, 0);
  partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));

  IF partition_oid IS NULL THEN
    -- Only one transaction should attempt DDL. Other creators wait as shared
    -- readers so they can recheck the committed partition together instead of
    -- forming a queue of exclusive transaction locks.
    SELECT pg_try_advisory_xact_lock(advisory_key)
    INTO exclusive_lock_acquired;
    IF exclusive_lock_acquired THEN
      partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));
      IF partition_oid IS NULL THEN
        EXECUTE format(
          'CREATE TABLE toolycity.%I PARTITION OF toolycity.realtime_vehicle_observations FOR VALUES FROM (%L::timestamptz) TO (%L::timestamptz)',
          partition_name, start_at, end_at
        );
      END IF;
    ELSE
      PERFORM pg_advisory_xact_lock_shared(advisory_key);
      RAISE EXCEPTION 'realtime observation partition creation is in progress'
        USING ERRCODE = '40001';
    END IF;
  ELSE
    SELECT pg_try_advisory_xact_lock_shared(advisory_key)
    INTO shared_lock_acquired;
    IF NOT shared_lock_acquired THEN
      -- A previous call in this transaction may already own the stronger
      -- creation lock. Reusing it is safe; waiting for a different exclusive
      -- owner would leave this statement with a stale catalog snapshot.
      SELECT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_locks AS held
        WHERE held.locktype = 'advisory'
          AND held.database = (
            SELECT oid FROM pg_catalog.pg_database
            WHERE datname = current_database()
          )
          AND held.pid = pg_backend_pid()
          AND held.classid::bigint = ((advisory_key >> 32) & 4294967295)
          AND held.objid::bigint = (advisory_key & 4294967295)
          AND held.objsubid = 1
          AND held.mode = 'ExclusiveLock'
          AND held.granted
      ) INTO own_exclusive_lock;
      IF NOT own_exclusive_lock THEN
        PERFORM pg_advisory_xact_lock_shared(advisory_key);
        RAISE EXCEPTION 'realtime observation partition changed during admission'
          USING ERRCODE = '40001';
      END IF;
    END IF;
  END IF;

  partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));
  IF partition_oid IS NULL THEN
    IF shared_lock_acquired THEN
      RAISE EXCEPTION 'realtime observation partition changed during admission'
        USING ERRCODE = '40001';
    END IF;
    RAISE EXCEPTION 'realtime observation partition disappeared during creation'
      USING ERRCODE = '40001';
  END IF;

  IF NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_inherits
    WHERE inhrelid = partition_oid
      AND inhparent = 'toolycity.realtime_vehicle_observations'::regclass
  ) THEN
    RAISE EXCEPTION 'realtime observation partition name is occupied by a non-child relation';
  END IF;

  SELECT pg_catalog.pg_get_expr(child.relpartbound, child.oid)
  INTO bound_text
  FROM pg_catalog.pg_class AS child
  WHERE child.oid = partition_oid
    AND child.relispartition;
  bounds := regexp_match(
    bound_text,
    $$FROM\s+\('([^']+)'\)\s+TO\s+\('([^']+)'\)$$
  );
  IF bounds IS NULL
    OR bounds[1]::timestamptz <> start_at
    OR bounds[2]::timestamptz <> end_at
  THEN
    RAISE EXCEPTION 'realtime observation partition has invalid UTC bounds';
  END IF;

  RETURN true;
END
$function$;
