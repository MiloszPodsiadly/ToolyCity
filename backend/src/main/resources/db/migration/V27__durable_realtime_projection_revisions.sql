ALTER TABLE toolycity.realtime_typed_feed_state
  ADD COLUMN last_projection_revision bigint NOT NULL DEFAULT 0
    CHECK (last_projection_revision >= 0);

UPDATE toolycity.realtime_typed_feed_state AS feed
SET last_projection_revision = COALESCE(
  (
    SELECT max(state.current_revision)
    FROM toolycity.realtime_typed_entity_state AS state
    WHERE state.provider_id = feed.provider_id
      AND state.dataset_id = feed.dataset_id
      AND state.feed_id = feed.feed_id
      AND state.feed_scope_id = feed.feed_scope_id
      AND state.capability = feed.capability
  ),
  0
);

ALTER TABLE toolycity.realtime_latest_vehicle_state
  ALTER COLUMN projection_revision SET DEFAULT 1;

WITH promoted AS (
  UPDATE toolycity.realtime_latest_vehicle_state AS state
  SET projection_revision = 1
  WHERE state.projection_revision = 0
    AND GREATEST(
      state.position_received_at,
      COALESCE(state.status_received_at, state.position_received_at)
    ) + interval '300 seconds' > clock_timestamp()
  RETURNING state.provider_id, state.namespace_kind, state.namespace_value,
            state.vehicle_id, state.projection_revision
)
INSERT INTO toolycity.realtime_projection_intent (
  provider_id, namespace_kind, namespace_value, vehicle_id,
  projection_revision
)
SELECT provider_id, namespace_kind, namespace_value, vehicle_id,
       projection_revision
FROM promoted
ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
DO UPDATE SET projection_revision = EXCLUDED.projection_revision,
              requested_at = clock_timestamp()
WHERE toolycity.realtime_projection_intent.projection_revision <
      EXCLUDED.projection_revision;

CREATE FUNCTION toolycity.acknowledge_realtime_projection(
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
  p_intent_revision bigint
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  removed_rows integer;
BEGIN
  IF p_projection_revision IS NULL
    OR p_intent_revision IS NULL
    OR p_projection_revision <= 0
    OR p_intent_revision <= 0
    OR p_projection_revision <> p_intent_revision
  THEN
    RETURN false;
  END IF;

  IF p_target_kind = 'vehicle'
    AND p_provider_id IS NOT NULL
    AND p_namespace_kind IS NOT NULL
    AND p_namespace_value IS NOT NULL
    AND p_vehicle_id IS NOT NULL
  THEN
    DELETE FROM toolycity.realtime_projection_intent AS intent
    USING toolycity.realtime_latest_vehicle_state AS state
    WHERE intent.provider_id = p_provider_id
      AND intent.namespace_kind = p_namespace_kind
      AND intent.namespace_value = p_namespace_value
      AND intent.vehicle_id = p_vehicle_id
      AND intent.projection_revision = p_intent_revision
      AND state.provider_id = intent.provider_id
      AND state.namespace_kind = intent.namespace_kind
      AND state.namespace_value = intent.namespace_value
      AND state.vehicle_id = intent.vehicle_id
      AND state.projection_revision = p_projection_revision;
  ELSIF p_target_kind = 'typed'
    AND p_provider_id IS NOT NULL
    AND p_dataset_id IS NOT NULL
    AND p_feed_id IS NOT NULL
    AND p_feed_scope_id IS NOT NULL
    AND p_capability IS NOT NULL
    AND p_entity_key IS NOT NULL
  THEN
    DELETE FROM toolycity.realtime_typed_projection_intent AS intent
    USING toolycity.realtime_typed_entity_state AS state
    WHERE intent.provider_id = p_provider_id
      AND intent.dataset_id = p_dataset_id
      AND intent.feed_id = p_feed_id
      AND intent.feed_scope_id = p_feed_scope_id
      AND intent.capability = p_capability
      AND intent.entity_key = p_entity_key
      AND intent.projection_revision = p_intent_revision
      AND state.provider_id = intent.provider_id
      AND state.dataset_id = intent.dataset_id
      AND state.feed_id = intent.feed_id
      AND state.feed_scope_id = intent.feed_scope_id
      AND state.capability = intent.capability
      AND state.entity_key = intent.entity_key
      AND state.current_revision = p_projection_revision;
  ELSE
    RAISE EXCEPTION 'invalid realtime projection acknowledgement target'
      USING ERRCODE = '22023';
  END IF;

  GET DIAGNOSTICS removed_rows = ROW_COUNT;
  RETURN removed_rows = 1;
END
$function$;

REVOKE ALL ON FUNCTION toolycity.acknowledge_realtime_projection(
  text, text, text, text, text, text, text, bigint, text, text, bigint, bigint
) FROM PUBLIC;

REVOKE DELETE ON TABLE toolycity.realtime_projection_intent,
                           toolycity.realtime_typed_projection_intent
  FROM toolycity_app;

GRANT EXECUTE ON FUNCTION toolycity.acknowledge_realtime_projection(
  text, text, text, text, text, text, text, bigint, text, text, bigint, bigint
) TO toolycity_app;
