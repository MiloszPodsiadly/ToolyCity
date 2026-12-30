CREATE TABLE toolycity.realtime_vehicle_identity_capacity (
  capacity_scope text NOT NULL
    CHECK (capacity_scope IN ('global', 'provider', 'namespace')),
  provider_id text COLLATE "C",
  namespace_kind text
    CHECK (namespace_kind IS NULL OR namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C",
  retained_identities bigint NOT NULL CHECK (retained_identities >= 0),
  capacity_limit integer NOT NULL CHECK (capacity_limit > 0),
  CONSTRAINT realtime_vehicle_identity_capacity_scope_unique
    UNIQUE NULLS NOT DISTINCT
      (capacity_scope, provider_id, namespace_kind, namespace_value),
  FOREIGN KEY (provider_id)
    REFERENCES toolycity.catalog_provider (provider_id),
  CHECK (
    (capacity_scope = 'global'
      AND provider_id IS NULL
      AND namespace_kind IS NULL
      AND namespace_value IS NULL
      AND capacity_limit <= 100000)
    OR
    (capacity_scope = 'provider'
      AND provider_id IS NOT NULL
      AND namespace_kind IS NULL
      AND namespace_value IS NULL
      AND capacity_limit <= 50000)
    OR
    (capacity_scope = 'namespace'
      AND provider_id IS NOT NULL
      AND namespace_kind IS NOT NULL
      AND namespace_value IS NOT NULL
      AND capacity_limit <= 25000)
  )
);

CREATE FUNCTION toolycity.set_realtime_vehicle_identity_capacity_limit()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, toolycity
AS $function$
BEGIN
  NEW.capacity_limit := CASE NEW.capacity_scope
    WHEN 'global' THEN 100000
    WHEN 'provider' THEN 50000
    WHEN 'namespace' THEN 25000
    ELSE NULL
  END;
  RETURN NEW;
END
$function$;

CREATE TRIGGER realtime_vehicle_identity_capacity_limit
BEFORE INSERT ON toolycity.realtime_vehicle_identity_capacity
FOR EACH ROW
EXECUTE FUNCTION toolycity.set_realtime_vehicle_identity_capacity_limit();

INSERT INTO toolycity.realtime_vehicle_identity_capacity (
  capacity_scope, retained_identities, capacity_limit
)
SELECT 'global', count(*), 100000
FROM toolycity.realtime_vehicle_identity;

INSERT INTO toolycity.realtime_vehicle_identity_capacity (
  capacity_scope, provider_id, retained_identities, capacity_limit
)
SELECT 'provider', provider.provider_id,
       count(identity.vehicle_id), 50000
FROM toolycity.catalog_provider AS provider
LEFT JOIN toolycity.realtime_vehicle_identity AS identity
  ON identity.provider_id = provider.provider_id
GROUP BY provider.provider_id;

INSERT INTO toolycity.realtime_vehicle_identity_capacity (
  capacity_scope, provider_id, namespace_kind, namespace_value,
  retained_identities, capacity_limit
)
SELECT 'namespace', provider_id, namespace_kind, namespace_value,
       count(*), 25000
FROM toolycity.realtime_vehicle_identity
GROUP BY provider_id, namespace_kind, namespace_value;

REVOKE ALL ON FUNCTION toolycity.set_realtime_vehicle_identity_capacity_limit()
  FROM PUBLIC;

GRANT SELECT,
      INSERT (capacity_scope, provider_id, namespace_kind, namespace_value,
              retained_identities),
      UPDATE (retained_identities)
  ON TABLE toolycity.realtime_vehicle_identity_capacity TO toolycity_app;
