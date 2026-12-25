CREATE TABLE toolycity.realtime_typed_feed_state (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  feed_scope_id bigint NOT NULL,
  scope_namespace_kind text NOT NULL
    CHECK (scope_namespace_kind IN ('dataset', 'identity_authority')),
  scope_namespace_value text COLLATE "C" NOT NULL,
  capability text NOT NULL CHECK (capability IN ('trip_updates', 'service_alerts')),
  last_snapshot_received_at timestamptz NOT NULL,
  last_snapshot_published_at timestamptz,
  last_generation_id text COLLATE "C" NOT NULL
    CHECK (last_generation_id ~ '^[0-9a-f]{64}$'),
  last_update_mode text NOT NULL CHECK (last_update_mode IN ('full', 'delta')),
  last_completeness text NOT NULL CHECK (last_completeness IN ('complete', 'partial')),
  retained_rows integer NOT NULL DEFAULT 0 CHECK (retained_rows BETWEEN 0 AND 8192),
  retained_bytes bigint NOT NULL DEFAULT 0
    CHECK (retained_bytes BETWEEN 0 AND 16777216),
  PRIMARY KEY (provider_id, dataset_id, feed_id, feed_scope_id, capability),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, feed_id, capability)
    REFERENCES toolycity.catalog_feed_capability (provider_id, feed_id, capability),
  FOREIGN KEY (
    provider_id, feed_id, feed_scope_id, scope_namespace_kind, scope_namespace_value
  ) REFERENCES toolycity.catalog_feed_identity_scope
    (provider_id, feed_id, scope_id, namespace_kind, namespace_value),
  FOREIGN KEY (
    provider_id, feed_id, scope_namespace_kind, scope_namespace_value, dataset_id
  ) REFERENCES toolycity.catalog_feed_identity_scope_dataset
    (provider_id, feed_id, namespace_kind, namespace_value, dataset_id),
  CHECK (retained_rows = 0 OR retained_bytes > 0)
);

CREATE TABLE toolycity.realtime_typed_entity_state (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  feed_scope_id bigint NOT NULL,
  capability text NOT NULL CHECK (capability IN ('trip_updates', 'service_alerts')),
  entity_key text COLLATE "C" NOT NULL CHECK (length(entity_key) BETWEEN 1 AND 1024),
  source_namespace_kind text NOT NULL
    CHECK (source_namespace_kind IN ('dataset', 'identity_authority')),
  source_namespace_value text COLLATE "C" NOT NULL,
  source_entity_id text COLLATE "C" NOT NULL
    CHECK (length(source_entity_id) BETWEEN 1 AND 512),
  trip_instance_id bigint,
  trip_namespace_kind text,
  trip_namespace_value text COLLATE "C",
  source_trip_id text COLLATE "C",
  source_service_date date,
  source_start_seconds integer CHECK (
    source_start_seconds IS NULL OR source_start_seconds BETWEEN 0 AND 172799
  ),
  source_relationship text,
  source_relationship_code text COLLATE "C",
  source_observed_at timestamptz,
  source_published_at timestamptz,
  source_received_at timestamptz NOT NULL,
  source_quality text NOT NULL
    CHECK (source_quality IN ('resolved', 'unresolved', 'ambiguous', 'source_scoped', 'deleted')),
  content_fingerprint text COLLATE "C" NOT NULL
    CHECK (content_fingerprint ~ '^[0-9a-f]{64}$'),
  payload jsonb,
  is_active boolean NOT NULL,
  current_revision bigint NOT NULL CHECK (current_revision > 0),
  expires_at timestamptz NOT NULL,
  PRIMARY KEY (
    provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key
  ),
  FOREIGN KEY (provider_id, dataset_id, feed_id, feed_scope_id, capability)
    REFERENCES toolycity.realtime_typed_feed_state
      (provider_id, dataset_id, feed_id, feed_scope_id, capability),
  FOREIGN KEY (trip_instance_id)
    REFERENCES toolycity.realtime_trip_instances (trip_instance_id),
  CHECK (
    (trip_namespace_kind IS NULL AND trip_namespace_value IS NULL) OR
    (trip_namespace_kind IN ('dataset', 'identity_authority')
      AND trip_namespace_value IS NOT NULL)
  ),
  CHECK (
    (trip_instance_id IS NULL AND source_quality <> 'resolved') OR
    (trip_instance_id IS NOT NULL AND source_quality = 'resolved')
  ),
  CHECK (
    (is_active AND payload IS NOT NULL AND octet_length(payload::text) <= 65536) OR
    (NOT is_active AND payload IS NULL)
  ),
  CHECK (source_relationship IS NULL OR source_relationship IN (
    'scheduled', 'unscheduled', 'new', 'added', 'replacement', 'duplicated',
    'canceled', 'deleted', 'unknown'
  )),
  CHECK (
    (source_relationship = 'unknown' AND source_relationship_code IS NOT NULL) OR
    (source_relationship IS DISTINCT FROM 'unknown' AND source_relationship_code IS NULL)
  )
);

CREATE INDEX realtime_typed_entity_state_current_lookup
  ON toolycity.realtime_typed_entity_state
    (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
  WHERE is_active;

CREATE INDEX realtime_typed_entity_state_expiry
  ON toolycity.realtime_typed_entity_state
    (provider_id, dataset_id, feed_id, feed_scope_id, capability, expires_at);

CREATE INDEX realtime_typed_entity_state_global_expiry
  ON toolycity.realtime_typed_entity_state
    (expires_at, provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key);

CREATE TABLE toolycity.realtime_typed_projection_intent (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  feed_scope_id bigint NOT NULL,
  capability text NOT NULL CHECK (capability IN ('trip_updates', 'service_alerts')),
  entity_key text COLLATE "C" NOT NULL,
  projection_revision bigint NOT NULL CHECK (projection_revision > 0),
  requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (
    provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key
  ),
  FOREIGN KEY (
    provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key
  ) REFERENCES toolycity.realtime_typed_entity_state
    (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
);

CREATE INDEX realtime_typed_projection_intent_pending
  ON toolycity.realtime_typed_projection_intent (requested_at, provider_id, feed_id);

CREATE FUNCTION toolycity.lock_realtime_typed_snapshot_scope(
  p_provider_id text,
  p_dataset_id text,
  p_feed_id text,
  p_namespace_kind text,
  p_namespace_value text,
  p_region_id text,
  p_network_id text,
  p_mode text,
  p_mode_source_code text,
  p_update_mode text,
  p_capability text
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
  IF p_capability NOT IN ('trip_updates', 'service_alerts') THEN
    RETURN NULL;
  END IF;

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
   AND capability.capability = p_capability
  WHERE identity_scope.provider_id = p_provider_id
    AND identity_scope.feed_id = p_feed_id
    AND identity_scope.namespace_kind = p_namespace_kind
    AND identity_scope.namespace_value = p_namespace_value
    AND scope_dataset.dataset_id = p_dataset_id
    AND provider.certification = 'verified'
    AND provider.operational_state NOT IN ('unavailable', 'disabled')
    AND feed.feed_kind IN (p_capability, 'combined_realtime')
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
      AND region.capability = p_capability
      AND region.region_id = p_region_id
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  IF capability_mode_kind = 'subset' THEN
    PERFORM 1
    FROM toolycity.catalog_feed_capability_mode AS mode
    WHERE mode.provider_id = p_provider_id
      AND mode.feed_id = p_feed_id
      AND mode.capability = p_capability
      AND mode.mode = p_mode
      AND COALESCE(mode.mode_source_code, '') = COALESCE(p_mode_source_code, '')
    FOR SHARE;
    IF NOT FOUND THEN RETURN NULL; END IF;
  END IF;

  RETURN locked_scope_id;
END
$function$;

CREATE OR REPLACE FUNCTION toolycity.lock_realtime_identity_authorization(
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
    AND feed.feed_kind IN (
      'vehicle_positions', 'trip_updates', 'service_alerts', 'combined_realtime'
    )
    AND feed.source_format IN ('gtfs_realtime', 'json')
  ORDER BY identity_scope.scope_id
  LIMIT 1
  FOR SHARE OF provider, dataset, feed, identity_scope, scope_dataset, identity_role;

  RETURN COALESCE(authorized, false);
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.lock_realtime_typed_snapshot_scope(
    text, text, text, text, text, text, text, text, text, text, text
  )
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.lock_realtime_typed_snapshot_scope(
    text, text, text, text, text, text, text, text, text, text, text
  )
TO toolycity_app;

GRANT SELECT, INSERT, UPDATE, DELETE
  ON TABLE toolycity.realtime_typed_feed_state,
            toolycity.realtime_typed_entity_state,
            toolycity.realtime_typed_projection_intent
  TO toolycity_app;
