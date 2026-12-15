ALTER TABLE toolycity.storage_budget_state
  ADD COLUMN database_incarnation_id uuid,
  ADD COLUMN persistent_inventory_identity text COLLATE "C";

UPDATE toolycity.storage_budget_state
SET database_incarnation_id = gen_random_uuid()
WHERE singleton;

ALTER TABLE toolycity.storage_budget_state
  ALTER COLUMN database_incarnation_id SET NOT NULL,
  ADD CONSTRAINT storage_budget_persistent_inventory_identity_ck
    CHECK (
      persistent_inventory_identity IS NULL
      OR persistent_inventory_identity ~ '^[0-9a-f]{64}$'
    );

CREATE FUNCTION toolycity.read_storage_measurement_baseline()
RETURNS TABLE (
  project_name text,
  database_incarnation_id uuid,
  committed_growth_watermark bigint
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, toolycity
AS $function$
  SELECT budget.project_name,
         budget.database_incarnation_id,
         budget.committed_growth_watermark
  FROM toolycity.storage_budget_state AS budget
  WHERE budget.singleton
$function$;

REVOKE ALL ON FUNCTION toolycity.read_storage_measurement_baseline() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION toolycity.read_storage_measurement_baseline()
  TO toolycity_app;
