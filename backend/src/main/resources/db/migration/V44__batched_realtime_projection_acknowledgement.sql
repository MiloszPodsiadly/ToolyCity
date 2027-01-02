CREATE FUNCTION toolycity.acknowledge_realtime_projection_batch_owned(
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
  item_index integer;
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

  FOR item_index IN 1..item_count LOOP
    ordinal := item_index;
    acknowledged := toolycity.acknowledge_realtime_projection_owned(
      p_target_kinds[item_index],
      p_provider_ids[item_index],
      p_namespace_kinds[item_index],
      p_namespace_values[item_index],
      p_vehicle_ids[item_index],
      p_dataset_ids[item_index],
      p_feed_ids[item_index],
      p_feed_scope_ids[item_index],
      p_capabilities[item_index],
      p_entity_keys[item_index],
      p_projection_revisions[item_index],
      p_intent_revisions[item_index],
      p_owner_generation
    );
    RETURN NEXT;
  END LOOP;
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
