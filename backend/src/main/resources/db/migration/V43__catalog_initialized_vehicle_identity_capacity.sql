INSERT INTO toolycity.realtime_vehicle_identity_capacity (
  capacity_scope, provider_id, retained_identities, capacity_limit
)
SELECT 'provider', provider.provider_id,
       count(identity.vehicle_id), 50000
FROM toolycity.catalog_provider AS provider
LEFT JOIN toolycity.realtime_vehicle_identity AS identity
  ON identity.provider_id = provider.provider_id
GROUP BY provider.provider_id
ON CONFLICT ON CONSTRAINT realtime_vehicle_identity_capacity_scope_unique
DO NOTHING;

INSERT INTO toolycity.realtime_vehicle_identity_capacity (
  capacity_scope, provider_id, namespace_kind, namespace_value,
  retained_identities, capacity_limit
)
SELECT 'namespace', identity_scope.provider_id,
       identity_scope.namespace_kind, identity_scope.namespace_value,
       count(identity.vehicle_id), 25000
FROM (
  SELECT DISTINCT provider_id, namespace_kind, namespace_value
  FROM toolycity.catalog_feed_identity_scope
) AS identity_scope
LEFT JOIN toolycity.realtime_vehicle_identity AS identity
  ON identity.provider_id = identity_scope.provider_id
 AND identity.namespace_kind = identity_scope.namespace_kind
 AND identity.namespace_value = identity_scope.namespace_value
GROUP BY identity_scope.provider_id,
         identity_scope.namespace_kind,
         identity_scope.namespace_value
ON CONFLICT ON CONSTRAINT realtime_vehicle_identity_capacity_scope_unique
DO NOTHING;
