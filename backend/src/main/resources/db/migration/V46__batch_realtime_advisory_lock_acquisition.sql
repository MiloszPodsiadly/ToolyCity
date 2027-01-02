CREATE FUNCTION toolycity.lock_realtime_advisory_keys(p_lock_keys text[])
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  lock_key bigint;
BEGIN
  IF p_lock_keys IS NULL
     OR cardinality(p_lock_keys) > 256
     OR (cardinality(p_lock_keys) > 0 AND array_lower(p_lock_keys, 1) <> 1)
     OR EXISTS (
      SELECT 1 FROM unnest(p_lock_keys) AS input(key_value)
      WHERE input.key_value IS NULL
     ) THEN
    RAISE EXCEPTION USING
      ERRCODE = '22023',
      MESSAGE = 'realtime advisory lock batch is invalid';
  END IF;

  FOR lock_key IN
    SELECT DISTINCT hashtextextended(input.key_value, 0)
    FROM unnest(p_lock_keys) AS input(key_value)
    ORDER BY 1
  LOOP
    PERFORM pg_advisory_xact_lock(lock_key);
  END LOOP;
END
$function$;

REVOKE ALL ON FUNCTION toolycity.lock_realtime_advisory_keys(text[])
  FROM PUBLIC;
GRANT EXECUTE ON FUNCTION toolycity.lock_realtime_advisory_keys(text[])
  TO toolycity_app;
