CREATE OR REPLACE FUNCTION toolycity.acknowledge_realtime_projection_batch_owned(
  p_target_kinds text[],
  p_provider_ids text[],
  p_namespace_kinds text[],
  p_namespace_values text[],
  p_vehicle_ids text[],
  p_dataset_ids text[],
  p_feed_ids text[],
  p_feed_scope_ids bigint[],
  p_capabilities text[],
  p_entity_keys text[],
  p_projection_revisions bigint[],
  p_intent_revisions bigint[],
  p_owner_generation bigint
) RETURNS TABLE (ordinal integer, acknowledged boolean)
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  item_count integer;
BEGIN
  item_count := COALESCE(cardinality(p_target_kinds), 0);
  IF item_count > 64
     OR cardinality(p_provider_ids) IS DISTINCT FROM item_count
     OR cardinality(p_namespace_kinds) IS DISTINCT FROM item_count
     OR cardinality(p_namespace_values) IS DISTINCT FROM item_count
     OR cardinality(p_vehicle_ids) IS DISTINCT FROM item_count
     OR cardinality(p_dataset_ids) IS DISTINCT FROM item_count
     OR cardinality(p_feed_ids) IS DISTINCT FROM item_count
     OR cardinality(p_feed_scope_ids) IS DISTINCT FROM item_count
     OR cardinality(p_capabilities) IS DISTINCT FROM item_count
     OR cardinality(p_entity_keys) IS DISTINCT FROM item_count
     OR cardinality(p_projection_revisions) IS DISTINCT FROM item_count
     OR cardinality(p_intent_revisions) IS DISTINCT FROM item_count
     OR p_owner_generation IS NULL
     OR p_owner_generation <= 0 THEN
    RAISE EXCEPTION USING
      ERRCODE = '22023',
      MESSAGE = 'realtime projection acknowledgement batch is invalid';
  END IF;

  IF item_count = 0 THEN
    RETURN;
  END IF;

  IF array_lower(p_target_kinds, 1) <> 1
     OR array_lower(p_provider_ids, 1) <> 1
     OR array_lower(p_namespace_kinds, 1) <> 1
     OR array_lower(p_namespace_values, 1) <> 1
     OR array_lower(p_vehicle_ids, 1) <> 1
     OR array_lower(p_dataset_ids, 1) <> 1
     OR array_lower(p_feed_ids, 1) <> 1
     OR array_lower(p_feed_scope_ids, 1) <> 1
     OR array_lower(p_capabilities, 1) <> 1
     OR array_lower(p_entity_keys, 1) <> 1
     OR array_lower(p_projection_revisions, 1) <> 1
     OR array_lower(p_intent_revisions, 1) <> 1 THEN
    RAISE EXCEPTION USING
      ERRCODE = '22023',
      MESSAGE = 'realtime projection acknowledgement arrays must be one-based';
  END IF;

  IF EXISTS (
    SELECT 1
    FROM unnest(
      p_target_kinds,
      p_provider_ids,
      p_namespace_kinds,
      p_namespace_values,
      p_vehicle_ids,
      p_dataset_ids,
      p_feed_ids,
      p_feed_scope_ids,
      p_capabilities,
      p_entity_keys
    ) AS input(
      target_kind,
      provider_id,
      namespace_kind,
      namespace_value,
      vehicle_id,
      dataset_id,
      feed_id,
      feed_scope_id,
      capability,
      entity_key
    )
    WHERE input.target_kind IS NULL
       OR input.provider_id IS NULL
       OR (input.target_kind = 'vehicle' AND (
         input.namespace_kind IS NULL
         OR input.namespace_value IS NULL
         OR input.vehicle_id IS NULL
         OR input.dataset_id IS NOT NULL
         OR input.feed_id IS NOT NULL
         OR input.feed_scope_id IS NOT NULL
         OR input.capability IS NOT NULL
         OR input.entity_key IS NOT NULL
       ))
       OR (input.target_kind = 'typed' AND (
         input.namespace_kind IS NOT NULL
         OR input.namespace_value IS NOT NULL
         OR input.vehicle_id IS NOT NULL
         OR input.dataset_id IS NULL
         OR input.feed_id IS NULL
         OR input.feed_scope_id IS NULL
         OR input.capability IS NULL
         OR input.entity_key IS NULL
       ))
       OR input.target_kind NOT IN ('vehicle', 'typed')
  ) THEN
    RAISE EXCEPTION USING
      ERRCODE = '22023',
      MESSAGE = 'realtime projection acknowledgement target is invalid';
  END IF;

  IF EXISTS (
    SELECT 1
    FROM unnest(
      p_target_kinds,
      p_provider_ids,
      p_namespace_kinds,
      p_namespace_values,
      p_vehicle_ids,
      p_dataset_ids,
      p_feed_ids,
      p_feed_scope_ids,
      p_capabilities,
      p_entity_keys
    ) WITH ORDINALITY AS input(
      target_kind,
      provider_id,
      namespace_kind,
      namespace_value,
      vehicle_id,
      dataset_id,
      feed_id,
      feed_scope_id,
      capability,
      entity_key,
      ordinal
    )
    JOIN unnest(
      p_target_kinds,
      p_provider_ids,
      p_namespace_kinds,
      p_namespace_values,
      p_vehicle_ids,
      p_dataset_ids,
      p_feed_ids,
      p_feed_scope_ids,
      p_capabilities,
      p_entity_keys
    ) WITH ORDINALITY AS duplicate(
      target_kind,
      provider_id,
      namespace_kind,
      namespace_value,
      vehicle_id,
      dataset_id,
      feed_id,
      feed_scope_id,
      capability,
      entity_key,
      ordinal
    )
      ON duplicate.ordinal > input.ordinal
     AND duplicate.target_kind = input.target_kind
     AND duplicate.provider_id = input.provider_id
     AND duplicate.namespace_kind IS NOT DISTINCT FROM input.namespace_kind
     AND duplicate.namespace_value IS NOT DISTINCT FROM input.namespace_value
     AND duplicate.vehicle_id IS NOT DISTINCT FROM input.vehicle_id
     AND duplicate.dataset_id IS NOT DISTINCT FROM input.dataset_id
     AND duplicate.feed_id IS NOT DISTINCT FROM input.feed_id
     AND duplicate.feed_scope_id IS NOT DISTINCT FROM input.feed_scope_id
     AND duplicate.capability IS NOT DISTINCT FROM input.capability
     AND duplicate.entity_key IS NOT DISTINCT FROM input.entity_key
  ) THEN
    RAISE EXCEPTION USING
      ERRCODE = '22023',
      MESSAGE = 'realtime projection acknowledgement targets must be unique';
  END IF;

  PERFORM owner.singleton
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
  FOR UPDATE OF owner;

  IF NOT FOUND THEN
    RETURN QUERY
    SELECT input.ordinal::integer, false
    FROM unnest(p_target_kinds) WITH ORDINALITY AS input(target_kind, ordinal)
    ORDER BY input.ordinal;
    RETURN;
  END IF;

  RETURN QUERY
  WITH input AS MATERIALIZED (
    SELECT input.ordinal::integer AS ordinal,
      input.target_kind,
      input.provider_id,
      input.namespace_kind,
      input.namespace_value,
      input.vehicle_id,
      input.dataset_id,
      input.feed_id,
      input.feed_scope_id,
      input.capability,
      input.entity_key,
      input.projection_revision,
      input.intent_revision
    FROM unnest(
      p_target_kinds,
      p_provider_ids,
      p_namespace_kinds,
      p_namespace_values,
      p_vehicle_ids,
      p_dataset_ids,
      p_feed_ids,
      p_feed_scope_ids,
      p_capabilities,
      p_entity_keys,
      p_projection_revisions,
      p_intent_revisions
    ) WITH ORDINALITY AS input(
      target_kind,
      provider_id,
      namespace_kind,
      namespace_value,
      vehicle_id,
      dataset_id,
      feed_id,
      feed_scope_id,
      capability,
      entity_key,
      projection_revision,
      intent_revision,
      ordinal
    )
  ), vehicle_state AS MATERIALIZED (
    SELECT input.ordinal,
      state.provider_id,
      state.namespace_kind,
      state.namespace_value,
      state.vehicle_id,
      state.projection_revision
    FROM input
    JOIN toolycity.realtime_latest_vehicle_state AS state
      ON state.provider_id = input.provider_id
     AND state.namespace_kind = input.namespace_kind
     AND state.namespace_value = input.namespace_value
     AND state.vehicle_id = input.vehicle_id
     AND state.projection_revision = input.projection_revision
    WHERE input.target_kind = 'vehicle'
    ORDER BY input.provider_id, input.namespace_kind,
      input.namespace_value, input.vehicle_id COLLATE "C"
    FOR UPDATE OF state SKIP LOCKED
  ), typed_state AS MATERIALIZED (
    SELECT input.ordinal,
      state.provider_id,
      state.dataset_id,
      state.feed_id,
      state.feed_scope_id,
      state.capability,
      state.entity_key,
      state.current_revision
    FROM input
    JOIN toolycity.realtime_typed_entity_state AS state
      ON state.provider_id = input.provider_id
     AND state.dataset_id = input.dataset_id
     AND state.feed_id = input.feed_id
     AND state.feed_scope_id = input.feed_scope_id
     AND state.capability = input.capability
     AND state.entity_key = input.entity_key
     AND state.current_revision = input.projection_revision
    WHERE input.target_kind = 'typed'
    ORDER BY input.provider_id, input.dataset_id, input.feed_id,
      input.feed_scope_id, input.capability, input.entity_key COLLATE "C"
    FOR UPDATE OF state SKIP LOCKED
  ), vehicle_claimed AS MATERIALIZED (
    SELECT input.ordinal,
      input.provider_id,
      input.namespace_kind,
      input.namespace_value,
      input.vehicle_id,
      input.projection_revision,
      input.intent_revision
    FROM input
    JOIN vehicle_state AS state USING (ordinal)
    JOIN toolycity.realtime_projection_intent AS intent
      ON intent.provider_id = input.provider_id
     AND intent.namespace_kind = input.namespace_kind
     AND intent.namespace_value = input.namespace_value
     AND intent.vehicle_id = input.vehicle_id
     AND intent.projection_revision = input.intent_revision
    WHERE input.target_kind = 'vehicle'
    ORDER BY input.provider_id, input.namespace_kind,
      input.namespace_value, input.vehicle_id COLLATE "C"
    FOR UPDATE OF intent SKIP LOCKED
  ), typed_claimed AS MATERIALIZED (
    SELECT input.ordinal,
      input.provider_id,
      input.dataset_id,
      input.feed_id,
      input.feed_scope_id,
      input.capability,
      input.entity_key,
      input.projection_revision,
      input.intent_revision
    FROM input
    JOIN typed_state AS state USING (ordinal)
    JOIN toolycity.realtime_typed_projection_intent AS intent
      ON intent.provider_id = input.provider_id
     AND intent.dataset_id = input.dataset_id
     AND intent.feed_id = input.feed_id
     AND intent.feed_scope_id = input.feed_scope_id
     AND intent.capability = input.capability
     AND intent.entity_key = input.entity_key
     AND intent.projection_revision = input.intent_revision
    WHERE input.target_kind = 'typed'
    ORDER BY input.provider_id, input.dataset_id, input.feed_id,
      input.feed_scope_id, input.capability, input.entity_key COLLATE "C"
    FOR UPDATE OF intent SKIP LOCKED
  ), vehicle_deleted AS (
    DELETE FROM toolycity.realtime_projection_intent AS intent
    USING vehicle_claimed AS claimed, vehicle_state AS state
    WHERE claimed.ordinal = state.ordinal
      AND intent.provider_id = claimed.provider_id
      AND intent.namespace_kind = claimed.namespace_kind
      AND intent.namespace_value = claimed.namespace_value
      AND intent.vehicle_id = claimed.vehicle_id
      AND intent.projection_revision = claimed.intent_revision
      AND state.projection_revision = claimed.projection_revision
    RETURNING intent.provider_id, intent.namespace_kind,
      intent.namespace_value, intent.vehicle_id
  ), typed_deleted AS (
    DELETE FROM toolycity.realtime_typed_projection_intent AS intent
    USING typed_claimed AS claimed, typed_state AS state
    WHERE claimed.ordinal = state.ordinal
      AND intent.provider_id = claimed.provider_id
      AND intent.dataset_id = claimed.dataset_id
      AND intent.feed_id = claimed.feed_id
      AND intent.feed_scope_id = claimed.feed_scope_id
      AND intent.capability = claimed.capability
      AND intent.entity_key = claimed.entity_key
      AND intent.projection_revision = claimed.intent_revision
      AND state.current_revision = claimed.projection_revision
    RETURNING intent.provider_id, intent.dataset_id, intent.feed_id,
      intent.feed_scope_id, intent.capability, intent.entity_key
  ), deleted_ordinals AS (
    SELECT input.ordinal
    FROM input
    JOIN vehicle_deleted AS deleted
      ON deleted.provider_id = input.provider_id
     AND deleted.namespace_kind = input.namespace_kind
     AND deleted.namespace_value = input.namespace_value
     AND deleted.vehicle_id = input.vehicle_id
    WHERE input.target_kind = 'vehicle'
    UNION ALL
    SELECT input.ordinal
    FROM input
    JOIN typed_deleted AS deleted
      ON deleted.provider_id = input.provider_id
     AND deleted.dataset_id = input.dataset_id
     AND deleted.feed_id = input.feed_id
     AND deleted.feed_scope_id = input.feed_scope_id
     AND deleted.capability = input.capability
     AND deleted.entity_key = input.entity_key
    WHERE input.target_kind = 'typed'
  )
  SELECT input.ordinal, deleted.ordinal IS NOT NULL
  FROM input
  LEFT JOIN deleted_ordinals AS deleted USING (ordinal)
  ORDER BY input.ordinal;
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.acknowledge_realtime_projection_batch_owned(
    text[], text[], text[], text[], text[], text[], text[], bigint[], text[],
    text[], bigint[], bigint[], bigint
  ) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
  toolycity.acknowledge_realtime_projection_batch_owned(
    text[], text[], text[], text[], text[], text[], text[], bigint[], text[],
    text[], bigint[], bigint[], bigint
  ) TO toolycity_app;
