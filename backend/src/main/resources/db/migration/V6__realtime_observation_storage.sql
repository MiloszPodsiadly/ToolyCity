ALTER TABLE toolycity.schedule_trip
  ADD CONSTRAINT schedule_trip_instance_service_unique
  UNIQUE (provider_id, dataset_id, version_id, trip_id, service_id);

CREATE TABLE toolycity.realtime_vehicle_identity (
  provider_id text COLLATE "C" NOT NULL,
  namespace_kind text NOT NULL CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  dataset_namespace_id text COLLATE "C",
  authority_namespace_id text COLLATE "C",
  vehicle_id text COLLATE "C" NOT NULL,
  first_received_at timestamptz NOT NULL,
  last_received_at timestamptz NOT NULL,
  PRIMARY KEY (provider_id, namespace_kind, namespace_value, vehicle_id),
  FOREIGN KEY (provider_id, dataset_namespace_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, authority_namespace_id)
    REFERENCES toolycity.catalog_identity_authority (provider_id, authority_id),
  CHECK (first_received_at <= last_received_at),
  CHECK (
    (namespace_kind = 'dataset' AND dataset_namespace_id = namespace_value AND authority_namespace_id IS NULL)
    OR
    (namespace_kind = 'identity_authority' AND dataset_namespace_id IS NULL AND authority_namespace_id = namespace_value)
  )
);

CREATE TABLE toolycity.realtime_trip_instances (
  trip_instance_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  service_date date NOT NULL,
  occurrence_kind text NOT NULL CHECK (occurrence_kind IN ('scheduled', 'frequency')),
  occurrence_start_seconds bigint,
  created_at timestamptz NOT NULL DEFAULT transaction_timestamp(),
  CONSTRAINT realtime_trip_instances_occurrence_unique
    UNIQUE NULLS NOT DISTINCT
      (provider_id, dataset_id, version_id, trip_id, service_date,
       occurrence_kind, occurrence_start_seconds),
  FOREIGN KEY (provider_id, dataset_id, version_id, trip_id, service_id)
    REFERENCES toolycity.schedule_trip
      (provider_id, dataset_id, version_id, trip_id, service_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, service_id)
    REFERENCES toolycity.schedule_service_calendar
      (provider_id, dataset_id, version_id, service_id),
  CHECK (
    (occurrence_kind = 'scheduled' AND occurrence_start_seconds IS NULL)
    OR
    (occurrence_kind = 'frequency' AND occurrence_start_seconds IS NOT NULL
      AND occurrence_start_seconds >= 0)
  )
);

CREATE TABLE toolycity.realtime_vehicle_observations (
  received_at timestamptz NOT NULL,
  observation_id uuid NOT NULL DEFAULT gen_random_uuid(),
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  feed_scope_id bigint NOT NULL,
  scope_namespace_kind text NOT NULL CHECK (scope_namespace_kind IN ('dataset', 'identity_authority')),
  scope_namespace_value text COLLATE "C" NOT NULL,
  capability text NOT NULL CHECK (capability = 'vehicle_positions'),
  scope_region_id text COLLATE "C",
  scope_network_id text COLLATE "C",
  scope_mode text,
  scope_mode_source_code text COLLATE "C",
  admission_purpose text NOT NULL CHECK (admission_purpose = 'production'),
  snapshot_mode text NOT NULL CHECK (snapshot_mode IN ('full', 'delta')),
  snapshot_completeness text NOT NULL CHECK (snapshot_completeness IN ('complete', 'partial')),
  rejected_record_count bigint CHECK (rejected_record_count BETWEEN 0 AND 1000000000),
  omitted_record_count bigint CHECK (omitted_record_count BETWEEN 0 AND 1000000000),
  diagnostic_categories text[],
  snapshot_published_at timestamptz,
  snapshot_received_at timestamptz NOT NULL,
  source_schedule_version_hint text,
  feed_entity_id text COLLATE "C",
  source_observation_id text COLLATE "C",
  source_identity_evidence text NOT NULL CHECK (source_identity_evidence IN ('authoritative_source_id', 'no_stable_id', 'unknown')),
  observed_at timestamptz,
  unresolved_observed_local timestamp without time zone,
  unresolved_observed_zone text,
  published_at timestamptz,
  freshness_relation text NOT NULL CHECK (freshness_relation IN ('unknown_time', 'at_or_before_receipt', 'after_receipt')),
  freshness_delta_microseconds bigint,
  payload_kind text NOT NULL CHECK (payload_kind IN ('positioned', 'positionless')),
  position geometry(Point, 4326),
  position_evidence text CHECK (position_evidence IN ('observed', 'scheduled', 'estimated')),
  vehicle_namespace_kind text,
  vehicle_namespace_value text COLLATE "C",
  vehicle_id text COLLATE "C",
  vehicle_label text,
  vehicle_fleet_number text,
  speed_metres_per_second double precision CHECK (speed_metres_per_second IS NULL OR (speed_metres_per_second >= 0 AND speed_metres_per_second < 'Infinity'::double precision)),
  bearing_degrees double precision CHECK (bearing_degrees IS NULL OR (bearing_degrees >= 0 AND bearing_degrees < 360 AND bearing_degrees < 'Infinity'::double precision)),
  trip_namespace_kind text,
  trip_namespace_value text COLLATE "C",
  source_trip_id text COLLATE "C",
  source_route_id text COLLATE "C",
  source_route_label text,
  source_service_date date,
  source_start_seconds bigint,
  source_direction_id text COLLATE "C",
  source_block_or_brigade text,
  source_trip_relationship text,
  source_trip_relationship_code text COLLATE "C",
  source_new_occurrence_trip_id text COLLATE "C",
  source_new_occurrence_service_date date,
  source_new_occurrence_start_seconds bigint,
  trip_resolution text CHECK (trip_resolution IN ('resolved', 'unresolved', 'ambiguous')),
  trip_resolution_reason text,
  trip_candidates_at_least integer,
  trip_instance_id bigint,
  stop_namespace_kind text,
  stop_namespace_value text COLLATE "C",
  stop_id text COLLATE "C",
  stop_sequence bigint CHECK (stop_sequence IS NULL OR stop_sequence >= 0),
  occupancy_status text,
  occupancy_source_code text COLLATE "C",
  stop_status text,
  stop_status_source_code text COLLATE "C",
  PRIMARY KEY (received_at, observation_id),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id),
  FOREIGN KEY (scope_region_id)
    REFERENCES toolycity.catalog_region (region_id),
  FOREIGN KEY (scope_network_id)
    REFERENCES toolycity.catalog_network (network_id),
  FOREIGN KEY (provider_id, feed_id, capability)
    REFERENCES toolycity.catalog_feed_capability (provider_id, feed_id, capability),
  FOREIGN KEY (provider_id, feed_id, feed_scope_id, scope_namespace_kind, scope_namespace_value)
    REFERENCES toolycity.catalog_feed_identity_scope
      (provider_id, feed_id, scope_id, namespace_kind, namespace_value),
  FOREIGN KEY (provider_id, feed_id, scope_namespace_kind, scope_namespace_value, dataset_id)
    REFERENCES toolycity.catalog_feed_identity_scope_dataset
      (provider_id, feed_id, namespace_kind, namespace_value, dataset_id),
  FOREIGN KEY (provider_id, vehicle_namespace_kind, vehicle_namespace_value, vehicle_id)
    REFERENCES toolycity.realtime_vehicle_identity
      (provider_id, namespace_kind, namespace_value, vehicle_id),
  FOREIGN KEY (trip_instance_id)
    REFERENCES toolycity.realtime_trip_instances (trip_instance_id),
  CHECK (
    (source_identity_evidence = 'authoritative_source_id' AND source_observation_id IS NOT NULL)
    OR
    (source_identity_evidence IN ('no_stable_id', 'unknown') AND source_observation_id IS NULL)
  ),
  CHECK ((observed_at IS NULL) OR (unresolved_observed_local IS NULL AND unresolved_observed_zone IS NULL)),
  CHECK ((unresolved_observed_local IS NULL) = (unresolved_observed_zone IS NULL)),
  CHECK (
    (freshness_relation = 'unknown_time' AND observed_at IS NULL AND freshness_delta_microseconds IS NULL)
    OR
    (freshness_relation = 'at_or_before_receipt' AND observed_at IS NOT NULL AND observed_at <= received_at AND freshness_delta_microseconds IS NOT NULL AND freshness_delta_microseconds >= 0)
    OR
    (freshness_relation = 'after_receipt' AND observed_at IS NOT NULL AND observed_at > received_at AND freshness_delta_microseconds IS NOT NULL AND freshness_delta_microseconds > 0)
  ),
  CHECK (
    (payload_kind = 'positioned' AND position IS NOT NULL AND position_evidence IS NOT NULL)
    OR
    (payload_kind = 'positionless' AND position IS NULL AND position_evidence IS NULL AND speed_metres_per_second IS NULL AND bearing_degrees IS NULL AND vehicle_label IS NULL AND vehicle_fleet_number IS NULL)
  ),
  CHECK (position IS NULL OR NOT ST_IsEmpty(position)),
  CHECK (
    (vehicle_id IS NULL AND vehicle_namespace_kind IS NULL AND vehicle_namespace_value IS NULL)
    OR
    (vehicle_id IS NOT NULL AND vehicle_namespace_kind IN ('dataset', 'identity_authority') AND vehicle_namespace_value IS NOT NULL)
  ),
  CHECK (
    (trip_resolution IS NULL AND trip_instance_id IS NULL AND trip_namespace_kind IS NULL AND trip_namespace_value IS NULL)
    OR
    (trip_resolution IS NOT NULL AND trip_namespace_kind IN ('dataset', 'identity_authority') AND trip_namespace_value IS NOT NULL)
  ),
  CHECK ((trip_resolution = 'resolved' AND trip_instance_id IS NOT NULL) OR (trip_resolution IS DISTINCT FROM 'resolved' AND trip_instance_id IS NULL)),
  CHECK ((trip_resolution = 'ambiguous' AND trip_candidates_at_least >= 2) OR (trip_resolution IS DISTINCT FROM 'ambiguous' AND trip_candidates_at_least IS NULL)),
  CHECK (
    (trip_resolution = 'resolved' AND trip_resolution_reason IS NULL)
    OR (trip_resolution IN ('unresolved', 'ambiguous') AND trip_resolution_reason IS NOT NULL)
    OR trip_resolution IS NULL
  ),
  CHECK (source_trip_relationship = 'unknown' OR (source_trip_relationship IS DISTINCT FROM 'unknown' AND source_trip_relationship_code IS NULL)),
  CHECK ((source_new_occurrence_trip_id IS NULL AND source_new_occurrence_service_date IS NULL AND source_new_occurrence_start_seconds IS NULL) OR (source_trip_relationship = 'duplicated' AND source_new_occurrence_trip_id IS NOT NULL AND source_new_occurrence_service_date IS NOT NULL)),
  CHECK ((stop_id IS NULL AND stop_namespace_kind IS NULL AND stop_namespace_value IS NULL) OR (stop_id IS NOT NULL AND stop_namespace_kind IN ('dataset', 'identity_authority') AND stop_namespace_value IS NOT NULL)),
  CHECK (occupancy_status = 'unknown' OR (occupancy_status IS DISTINCT FROM 'unknown' AND occupancy_source_code IS NULL)),
  CHECK ((stop_status = 'unknown' AND stop_status_source_code IS NOT NULL) OR (stop_status IS DISTINCT FROM 'unknown' AND stop_status_source_code IS NULL)),
  CHECK (diagnostic_categories IS NULL OR cardinality(diagnostic_categories) <= 4)
) PARTITION BY RANGE (received_at);

CREATE TABLE toolycity.realtime_latest_vehicle_state (
  provider_id text COLLATE "C" NOT NULL,
  namespace_kind text NOT NULL CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  vehicle_id text COLLATE "C" NOT NULL,
  position geometry(Point, 4326) NOT NULL,
  position_observed_at timestamptz NOT NULL,
  position_evidence text NOT NULL CHECK (position_evidence IN ('observed', 'scheduled', 'estimated')),
  position_received_at timestamptz NOT NULL,
  position_observation_id uuid NOT NULL,
  position_dataset_id text COLLATE "C" NOT NULL,
  status_observed_at timestamptz,
  status_received_at timestamptz,
  status_observation_id uuid,
  status_trip_instance_id bigint,
  status_stop_namespace_kind text,
  status_stop_namespace_value text COLLATE "C",
  status_stop_id text COLLATE "C",
  status_stop_sequence bigint CHECK (status_stop_sequence IS NULL OR status_stop_sequence >= 0),
  status_occupancy text,
  status_occupancy_source_code text COLLATE "C",
  status_vehicle_stop_status text,
  status_vehicle_stop_status_source_code text COLLATE "C",
  PRIMARY KEY (provider_id, namespace_kind, namespace_value, vehicle_id),
  FOREIGN KEY (provider_id, namespace_kind, namespace_value, vehicle_id)
    REFERENCES toolycity.realtime_vehicle_identity
      (provider_id, namespace_kind, namespace_value, vehicle_id),
  FOREIGN KEY (position_received_at, position_observation_id)
    REFERENCES toolycity.realtime_vehicle_observations (received_at, observation_id),
  FOREIGN KEY (status_received_at, status_observation_id)
    REFERENCES toolycity.realtime_vehicle_observations (received_at, observation_id),
  FOREIGN KEY (status_trip_instance_id)
    REFERENCES toolycity.realtime_trip_instances (trip_instance_id),
  FOREIGN KEY (provider_id, position_dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  CHECK ((status_observed_at IS NULL AND status_received_at IS NULL AND status_observation_id IS NULL) OR (status_observed_at IS NOT NULL AND status_received_at IS NOT NULL AND status_observation_id IS NOT NULL)),
  CHECK (NOT ST_IsEmpty(position)),
  CHECK ((status_stop_id IS NULL AND status_stop_namespace_kind IS NULL AND status_stop_namespace_value IS NULL) OR (status_stop_id IS NOT NULL AND status_stop_namespace_kind IN ('dataset', 'identity_authority') AND status_stop_namespace_value IS NOT NULL)),
  CHECK (status_occupancy = 'unknown' OR (status_occupancy IS DISTINCT FROM 'unknown' AND status_occupancy_source_code IS NULL)),
  CHECK ((status_vehicle_stop_status = 'unknown' AND status_vehicle_stop_status_source_code IS NOT NULL) OR (status_vehicle_stop_status IS DISTINCT FROM 'unknown' AND status_vehicle_stop_status_source_code IS NULL))
);

CREATE INDEX realtime_vehicle_observations_received_brin
  ON toolycity.realtime_vehicle_observations USING brin (received_at);
CREATE INDEX realtime_vehicle_observations_source_lookup
  ON toolycity.realtime_vehicle_observations
    (provider_id, dataset_id, feed_id, feed_scope_id, feed_entity_id, received_at DESC)
  WHERE feed_entity_id IS NOT NULL;
CREATE INDEX realtime_vehicle_observations_vehicle_history
  ON toolycity.realtime_vehicle_observations
    (provider_id, vehicle_namespace_kind, vehicle_namespace_value, vehicle_id, received_at DESC)
  WHERE vehicle_id IS NOT NULL;
CREATE INDEX realtime_latest_vehicle_state_position_gist
  ON toolycity.realtime_latest_vehicle_state USING gist (position);
CREATE INDEX realtime_latest_vehicle_state_dataset_received
  ON toolycity.realtime_latest_vehicle_state
    (provider_id, position_dataset_id, position_received_at DESC);

CREATE FUNCTION toolycity.ensure_realtime_vehicle_observation_partition(
  p_received_at timestamptz
) RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, toolycity
SET TimeZone = 'UTC'
AS $function$
DECLARE
  utc_day date;
  current_utc_day date;
  partition_name text;
  partition_oid oid;
  start_at timestamptz;
  end_at timestamptz;
BEGIN
  IF p_received_at IS NULL
    OR p_received_at < transaction_timestamp() - interval '7 days'
    OR p_received_at >= transaction_timestamp() + interval '30 days'
  THEN
    RETURN false;
  END IF;

  utc_day := (p_received_at AT TIME ZONE 'UTC')::date;
  current_utc_day := (transaction_timestamp() AT TIME ZONE 'UTC')::date;
  IF utc_day < current_utc_day - 7 OR utc_day > current_utc_day + 30 THEN
    RETURN false;
  END IF;

  partition_name := 'realtime_vehicle_observations_' || to_char(utc_day, 'YYYYMMDD');
  start_at := utc_day::timestamp AT TIME ZONE 'UTC';
  end_at := (utc_day + 1)::timestamp AT TIME ZONE 'UTC';
  PERFORM pg_advisory_xact_lock(hashtextextended('toolycity:' || partition_name, 0));

  partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));
  IF partition_oid IS NULL THEN
    EXECUTE format(
      'CREATE TABLE toolycity.%I PARTITION OF toolycity.realtime_vehicle_observations FOR VALUES FROM (%L::timestamptz) TO (%L::timestamptz)',
      partition_name, start_at, end_at
    );
  ELSIF NOT EXISTS (
    SELECT 1 FROM pg_inherits
    WHERE inhrelid = partition_oid
      AND inhparent = 'toolycity.realtime_vehicle_observations'::regclass
  ) THEN
    RAISE EXCEPTION 'realtime observation partition name is occupied';
  END IF;

  RETURN true;
END
$function$;

REVOKE ALL ON TABLE
  toolycity.realtime_vehicle_identity,
  toolycity.realtime_trip_instances,
  toolycity.realtime_vehicle_observations,
  toolycity.realtime_latest_vehicle_state
FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE ON TABLE
  toolycity.realtime_vehicle_identity,
  toolycity.realtime_trip_instances
TO toolycity_app;
GRANT SELECT, INSERT ON TABLE toolycity.realtime_vehicle_observations TO toolycity_app;
GRANT SELECT, INSERT, UPDATE ON TABLE toolycity.realtime_latest_vehicle_state TO toolycity_app;
GRANT USAGE, SELECT ON SEQUENCE
  toolycity.realtime_trip_instances_trip_instance_id_seq
TO toolycity_app;
REVOKE ALL ON FUNCTION
  toolycity.ensure_realtime_vehicle_observation_partition(timestamptz)
FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
  toolycity.ensure_realtime_vehicle_observation_partition(timestamptz)
TO toolycity_app;
