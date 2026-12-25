CREATE TABLE toolycity.realtime_projection_owner_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  generation bigint NOT NULL CHECK (generation >= 0),
  backend_pid integer CHECK (backend_pid IS NULL OR backend_pid > 0)
);

INSERT INTO toolycity.realtime_projection_owner_state(
  singleton, generation, backend_pid
)
VALUES (true, 0, NULL);

REVOKE ALL ON TABLE toolycity.realtime_projection_owner_state FROM PUBLIC;
REVOKE ALL ON TABLE toolycity.realtime_projection_owner_state
  FROM toolycity_app;

CREATE FUNCTION toolycity.acquire_realtime_projection_owner_generation()
RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  next_generation bigint;
BEGIN
  UPDATE toolycity.realtime_projection_owner_state
  SET generation = generation + 1,
      backend_pid = pg_backend_pid()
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
GRANT EXECUTE ON FUNCTION
  toolycity.acquire_realtime_projection_owner_generation() TO toolycity_app;

CREATE FUNCTION toolycity.acknowledge_realtime_projection_owned(
  p_target_kind text,
  p_provider_id text,
  p_namespace_kind text,
  p_namespace_value text,
  p_vehicle_id text,
  p_dataset_id text,
  p_feed_id text,
  p_feed_scope_id bigint,
  p_capability text,
  p_entity_key text,
  p_projection_revision bigint,
  p_intent_revision bigint,
  p_owner_generation bigint
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
BEGIN
  IF p_owner_generation IS NULL THEN
    RETURN false;
  END IF;

  PERFORM 1
  FROM toolycity.realtime_projection_owner_state AS owner
  WHERE owner.singleton
    AND owner.generation = p_owner_generation
    AND owner.backend_pid IS NOT NULL
    AND EXISTS (
      SELECT 1
      FROM pg_catalog.pg_locks AS held_lock
      WHERE held_lock.locktype = 'advisory'
        AND held_lock.pid = owner.backend_pid
        AND held_lock.database = (
          SELECT database.oid
          FROM pg_catalog.pg_database AS database
          WHERE database.datname = current_database()
        )
        AND held_lock.classid = (
          (hashtextextended('toolycity:realtime-projection-worker', 0) >> 32)
          & 4294967295
        )::oid
        AND held_lock.objid = (
          hashtextextended('toolycity:realtime-projection-worker', 0)
          & 4294967295
        )::oid
        AND held_lock.objsubid = 1
        AND held_lock.mode = 'ExclusiveLock'
        AND held_lock.granted
    )
  FOR UPDATE;

  IF NOT FOUND THEN
    RETURN false;
  END IF;

  RETURN toolycity.acknowledge_realtime_projection(
    p_target_kind,
    p_provider_id,
    p_namespace_kind,
    p_namespace_value,
    p_vehicle_id,
    p_dataset_id,
    p_feed_id,
    p_feed_scope_id,
    p_capability,
    p_entity_key,
    p_projection_revision,
    p_intent_revision
  );
END
$function$;

REVOKE ALL ON FUNCTION toolycity.acknowledge_realtime_projection_owned(
  text, text, text, text, text, text, text, bigint, text, text, bigint, bigint,
  bigint
) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION toolycity.acknowledge_realtime_projection(
  text, text, text, text, text, text, text, bigint, text, text, bigint, bigint
) FROM toolycity_app;
GRANT EXECUTE ON FUNCTION toolycity.acknowledge_realtime_projection_owned(
  text, text, text, text, text, text, text, bigint, text, text, bigint, bigint,
  bigint
) TO toolycity_app;
