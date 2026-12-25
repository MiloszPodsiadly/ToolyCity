CREATE OR REPLACE FUNCTION toolycity.acquire_realtime_projection_owner_generation()
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  next_generation bigint;
  lock_key bigint := pg_catalog.hashtextextended(
    'toolycity:realtime-projection-worker', 0
  );
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_locks AS held_lock
    WHERE held_lock.locktype = 'advisory'
      AND held_lock.pid = pg_catalog.pg_backend_pid()
      AND held_lock.database = (
        SELECT database.oid
        FROM pg_catalog.pg_database AS database
        WHERE database.datname = pg_catalog.current_database()
      )
      AND held_lock.classid = ((lock_key >> 32) & 4294967295)::oid
      AND held_lock.objid = (lock_key & 4294967295)::oid
      AND held_lock.objsubid = 1
      AND held_lock.mode = 'ExclusiveLock'
      AND held_lock.granted
  ) THEN
    RAISE EXCEPTION 'realtime projection owner generation requires the worker advisory lock'
      USING ERRCODE = '42501';
  END IF;

  UPDATE toolycity.realtime_projection_owner_state
  SET generation = generation + 1,
      backend_pid = pg_catalog.pg_backend_pid()
  WHERE singleton AND generation < 9223372036854775807
  RETURNING generation INTO next_generation;

  IF next_generation IS NULL THEN
    RAISE EXCEPTION 'realtime projection owner generation is exhausted'
      USING ERRCODE = '22003';
  END IF;

  RETURN next_generation;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.acquire_realtime_projection_owner_generation() FROM PUBLIC;
REVOKE ALL ON FUNCTION
  toolycity.acquire_realtime_projection_owner_generation() FROM toolycity_app;
GRANT EXECUTE ON FUNCTION
  toolycity.acquire_realtime_projection_owner_generation() TO toolycity_app;
