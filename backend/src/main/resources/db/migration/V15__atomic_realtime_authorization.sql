CREATE FUNCTION toolycity.lock_realtime_snapshot_scope(
  p_provider_id text,
  p_dataset_id text,
  p_feed_id text,
  p_namespace_kind text,
  p_namespace_value text,
  p_region_id text,
  p_network_id text,
  p_mode text,
  p_mode_source_code text,
  p_update_mode text
) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  locked_scope_id bigint;
  provider_region_kind text;
  provider_network_kind text;
  capability_region_kind text;
  capability_mode_kind text;
BEGIN
  SELECT identity_scope.scope_id,
         provider.region_coverage_kind,
         provider.network_coverage_kind,
         capability.region_coverage_kind,
         capability.mode_coverage_kind
  INTO locked_scope_id, provider_region_kind, provider_network_kind,
       capability_region_kind, capability_mode_kind
  FROM toolycity.catalog_feed_identity_scope AS identity_scope
  JOIN toolycity.catalog_provider AS provider
    ON provider.provider_id = identity_scope.provider_id
  JOIN toolycity.catalog_dataset AS dataset
    ON dataset.provider_id = identity_scope.provider_id
   AND dataset.dataset_id = p_dataset_id
  JOIN toolycity.catalog_feed AS feed
    ON feed.provider_id = identity_scope.provider_id
   AND feed.feed_id = identity_scope.feed_id
  JOIN toolycity.catalog_feed_identity_scope_dataset AS scope_dataset
    ON scope_dataset.provider_id = identity_scope.provider_id
   AND scope_dataset.feed_id = identity_scope.feed_id
   AND scope_dataset.scope_id = identity_scope.scope_id
   AND scope_dataset.namespace_kind = identity_scope.namespace_kind
   AND scope_dataset.namespace_value = identity_scope.namespace_value
  JOIN toolycity.catalog_feed_capability AS capability
    ON capability.provider_id = identity_scope.provider_id
   AND capability.feed_id = identity_scope.feed_id
   AND capability.capability = 'vehicle_positions'
  WHERE identity_scope.provider_id = p_provider_id
    AND identity_scope.feed_id = p_feed_id
    AND identity_scope.namespace_kind = p_namespace_kind
    AND identity_scope.namespace_value = p_namespace_value
    AND scope_dataset.dataset_id = p_dataset_id
    AND provider.certification = 'verified'
    AND provider.operational_state NOT IN ('unavailable', 'disabled')
    AND feed.feed_kind IN ('vehicle_positions', 'combined_realtime')
    AND feed.source_format IN ('gtfs_realtime', 'json')
    AND (
      (p_update_mode IS NULL
        AND feed.update_semantics IN ('full_only', 'delta_only', 'full_and_delta'))
      OR (p_update_mode = 'full'
        AND feed.update_semantics IN ('full_only', 'full_and_delta'))
      OR (p_update_mode = 'delta'
        AND feed.update_semantics IN ('delta_only', 'full_and_delta'))
    )
    AND capability.support = 'supported'
    AND (provider.region_coverage_kind = 'provider_wide'
      OR (provider.region_coverage_kind = 'subset' AND p_region_id IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM toolycity.catalog_provider_region_coverage AS region
          WHERE region.provider_id = provider.provider_id
            AND region.region_id = p_region_id
        )))
    AND (provider.network_coverage_kind = 'provider_wide'
      OR (provider.network_coverage_kind = 'subset' AND p_network_id IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM toolycity.catalog_provider_network_coverage AS network
          WHERE network.provider_id = provider.provider_id
            AND network.network_id = p_network_id
        )))
    AND (capability.region_coverage_kind = 'provider_wide'
      OR (capability.region_coverage_kind = 'subset' AND p_region_id IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM toolycity.catalog_feed_capability_region AS region
          WHERE region.provider_id = capability.provider_id
            AND region.feed_id = capability.feed_id
            AND region.capability = capability.capability
            AND region.region_id = p_region_id
        )))
    AND (capability.mode_coverage_kind = 'provider_wide'
      OR (capability.mode_coverage_kind = 'subset' AND p_mode IS NOT NULL
        AND EXISTS (
          SELECT 1 FROM toolycity.catalog_feed_capability_mode AS mode
          WHERE mode.provider_id = capability.provider_id
            AND mode.feed_id = capability.feed_id
            AND mode.capability = capability.capability
            AND mode.mode = p_mode
            AND COALESCE(mode.mode_source_code, '') = COALESCE(p_mode_source_code, '')
        )))
  ORDER BY identity_scope.scope_id
  LIMIT 1
  FOR SHARE OF provider, dataset, feed, identity_scope, scope_dataset, capability;

  IF locked_scope_id IS NULL THEN
    RETURN NULL;
  END IF;

  IF provider_region_kind = 'subset' THEN
    PERFORM 1
    FROM toolycity.catalog_provider_region_coverage AS region
    WHERE region.provider_id = p_provider_id
      AND region.region_id = p_region_id
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  IF provider_network_kind = 'subset' THEN
    PERFORM 1
    FROM toolycity.catalog_provider_network_coverage AS network
    WHERE network.provider_id = p_provider_id
      AND network.network_id = p_network_id
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  IF capability_region_kind = 'subset' THEN
    PERFORM 1
    FROM toolycity.catalog_feed_capability_region AS region
    WHERE region.provider_id = p_provider_id
      AND region.feed_id = p_feed_id
      AND region.capability = 'vehicle_positions'
      AND region.region_id = p_region_id
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  IF capability_mode_kind = 'subset' THEN
    PERFORM 1
    FROM toolycity.catalog_feed_capability_mode AS mode
    WHERE mode.provider_id = p_provider_id
      AND mode.feed_id = p_feed_id
      AND mode.capability = 'vehicle_positions'
      AND mode.mode = p_mode
      AND COALESCE(mode.mode_source_code, '') = COALESCE(p_mode_source_code, '')
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  RETURN locked_scope_id;
END
$function$;

CREATE FUNCTION toolycity.lock_realtime_identity_authorization(
  p_provider_id text,
  p_dataset_id text,
  p_feed_id text,
  p_namespace_kind text,
  p_namespace_value text,
  p_reference_role text
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  authorized boolean := false;
BEGIN
  SELECT true INTO authorized
  FROM toolycity.catalog_feed_identity_scope AS identity_scope
  JOIN toolycity.catalog_provider AS provider
    ON provider.provider_id = identity_scope.provider_id
  JOIN toolycity.catalog_dataset AS dataset
    ON dataset.provider_id = identity_scope.provider_id
   AND dataset.dataset_id = p_dataset_id
  JOIN toolycity.catalog_feed AS feed
    ON feed.provider_id = identity_scope.provider_id
   AND feed.feed_id = identity_scope.feed_id
  JOIN toolycity.catalog_feed_identity_scope_dataset AS scope_dataset
    ON scope_dataset.provider_id = identity_scope.provider_id
   AND scope_dataset.feed_id = identity_scope.feed_id
   AND scope_dataset.scope_id = identity_scope.scope_id
   AND scope_dataset.namespace_kind = identity_scope.namespace_kind
   AND scope_dataset.namespace_value = identity_scope.namespace_value
  JOIN toolycity.catalog_feed_identity_scope_role AS identity_role
    ON identity_role.provider_id = identity_scope.provider_id
   AND identity_role.feed_id = identity_scope.feed_id
   AND identity_role.scope_id = identity_scope.scope_id
  WHERE identity_scope.provider_id = p_provider_id
    AND identity_scope.feed_id = p_feed_id
    AND identity_scope.namespace_kind = p_namespace_kind
    AND identity_scope.namespace_value = p_namespace_value
    AND scope_dataset.dataset_id = p_dataset_id
    AND identity_role.reference_role = p_reference_role
    AND provider.certification = 'verified'
    AND provider.operational_state NOT IN ('unavailable', 'disabled')
    AND feed.feed_kind IN ('vehicle_positions', 'combined_realtime')
    AND feed.source_format IN ('gtfs_realtime', 'json')
  ORDER BY identity_scope.scope_id
  LIMIT 1
  FOR SHARE OF provider, dataset, feed, identity_scope, scope_dataset, identity_role;

  RETURN COALESCE(authorized, false);
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.lock_realtime_snapshot_scope(
    text, text, text, text, text, text, text, text, text, text
  ),
  toolycity.lock_realtime_identity_authorization(
    text, text, text, text, text, text
  )
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.lock_realtime_snapshot_scope(
    text, text, text, text, text, text, text, text, text, text
  ),
  toolycity.lock_realtime_identity_authorization(
    text, text, text, text, text, text
  )
TO toolycity_app;
