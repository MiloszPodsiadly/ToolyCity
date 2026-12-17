CREATE FUNCTION toolycity.lock_schedule_import_scope(
  p_provider_id text,
  p_dataset_id text,
  p_feed_id text
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
DECLARE
  locked_scope boolean := false;
BEGIN
  SELECT true INTO locked_scope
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
   AND capability.capability = 'static_schedule'
  WHERE identity_scope.provider_id = p_provider_id
    AND identity_scope.feed_id = p_feed_id
    AND identity_scope.namespace_kind = 'dataset'
    AND identity_scope.namespace_value = p_dataset_id
    AND scope_dataset.dataset_id = p_dataset_id
  ORDER BY identity_scope.scope_id
  LIMIT 1
  FOR SHARE OF provider, dataset, feed, identity_scope, scope_dataset, capability;

  RETURN COALESCE(locked_scope, false);
END
$function$;

REVOKE ALL ON FUNCTION
  toolycity.lock_schedule_import_scope(text, text, text)
FROM PUBLIC;

GRANT EXECUTE ON FUNCTION
  toolycity.lock_schedule_import_scope(text, text, text)
TO toolycity_app;
