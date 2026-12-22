CREATE TABLE toolycity.realtime_receipt_budget (
  shard_id smallint PRIMARY KEY CHECK (shard_id BETWEEN 0 AND 15),
  retained_rows integer NOT NULL DEFAULT 0
    CHECK (retained_rows BETWEEN 0 AND 8192),
  retained_bytes bigint NOT NULL DEFAULT 0
    CHECK (retained_bytes BETWEEN 0 AND 16777216),
  CHECK (retained_rows = 0 OR retained_bytes > 0)
);

INSERT INTO toolycity.realtime_receipt_budget (shard_id)
SELECT generate_series(0, 15)::smallint;

ALTER TABLE toolycity.realtime_latest_vehicle_state
  ADD COLUMN projection_revision bigint NOT NULL DEFAULT 0
    CHECK (projection_revision >= 0);

CREATE TABLE toolycity.realtime_projection_intent (
  provider_id text COLLATE "C" NOT NULL,
  namespace_kind text NOT NULL
    CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  vehicle_id text COLLATE "C" NOT NULL,
  projection_revision bigint NOT NULL CHECK (projection_revision > 0),
  requested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (provider_id, namespace_kind, namespace_value, vehicle_id),
  FOREIGN KEY (provider_id, namespace_kind, namespace_value, vehicle_id)
    REFERENCES toolycity.realtime_vehicle_identity
      (provider_id, namespace_kind, namespace_value, vehicle_id)
);

CREATE TABLE toolycity.realtime_measurement_identity (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  namespace_kind text NOT NULL
    CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  scope_region_id text COLLATE "C",
  scope_network_id text COLLATE "C",
  scope_mode text,
  scope_mode_source_code text COLLATE "C",
  admission_purpose text NOT NULL CHECK (admission_purpose = 'production'),
  capability text NOT NULL
    CHECK (capability IN ('vehicle_positions', 'trip_updates', 'service_alerts')),
  family text NOT NULL
    CHECK (family IN ('VehicleObserved', 'TripUpdated', 'ServiceAlertUpdated')),
  logical_measurement_id text COLLATE "C" NOT NULL
    CHECK (logical_measurement_id ~ '^[0-9a-f]{64}$'),
  canonical_fingerprint text COLLATE "C" NOT NULL
    CHECK (canonical_fingerprint ~ '^[0-9a-f]{64}$'),
  first_event_id text COLLATE "C" NOT NULL
    CHECK (first_event_id ~ '^[0-9a-f]{64}$'),
  expires_at timestamptz NOT NULL,
  capacity_shard smallint NOT NULL
    REFERENCES toolycity.realtime_receipt_budget (shard_id),
  estimated_bytes integer NOT NULL DEFAULT 1024 CHECK (estimated_bytes = 1024),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT realtime_measurement_identity_scope_unique
    UNIQUE NULLS NOT DISTINCT (
      provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
      scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
      admission_purpose, capability, logical_measurement_id
    ),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id),
  FOREIGN KEY (provider_id, feed_id, namespace_kind, namespace_value, dataset_id)
    REFERENCES toolycity.catalog_feed_identity_scope_dataset
      (provider_id, feed_id, namespace_kind, namespace_value, dataset_id),
  FOREIGN KEY (scope_region_id) REFERENCES toolycity.catalog_region (region_id),
  FOREIGN KEY (scope_network_id) REFERENCES toolycity.catalog_network (network_id),
  CHECK (
    (scope_mode IS NULL AND scope_mode_source_code IS NULL) OR
    (scope_mode = 'other' AND scope_mode_source_code IS NOT NULL) OR
    (scope_mode IN (
      'tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola',
      'funicular', 'trolleybus', 'unknown'
    ) AND scope_mode_source_code IS NULL)
  ),
  CHECK (
    (capability = 'vehicle_positions' AND family = 'VehicleObserved') OR
    (capability = 'trip_updates' AND family = 'TripUpdated') OR
    (capability = 'service_alerts' AND family = 'ServiceAlertUpdated')
  )
);

CREATE INDEX realtime_measurement_identity_expiry
  ON toolycity.realtime_measurement_identity (capacity_shard, expires_at);

CREATE TABLE toolycity.realtime_event_receipt (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  namespace_kind text NOT NULL
    CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  scope_region_id text COLLATE "C",
  scope_network_id text COLLATE "C",
  scope_mode text,
  scope_mode_source_code text COLLATE "C",
  admission_purpose text NOT NULL CHECK (admission_purpose = 'production'),
  capability text NOT NULL
    CHECK (capability IN ('vehicle_positions', 'trip_updates', 'service_alerts')),
  family text NOT NULL
    CHECK (family IN ('VehicleObserved', 'TripUpdated', 'ServiceAlertUpdated')),
  event_id text COLLATE "C" NOT NULL CHECK (event_id ~ '^[0-9a-f]{64}$'),
  logical_measurement_id text COLLATE "C" NOT NULL
    CHECK (logical_measurement_id ~ '^[0-9a-f]{64}$'),
  canonical_fingerprint text COLLATE "C" NOT NULL
    CHECK (canonical_fingerprint ~ '^[0-9a-f]{64}$'),
  topic text COLLATE "C" NOT NULL CHECK (topic IN (
    'toolycity.vehicle.observed.v1',
    'toolycity.trip.updated.v1',
    'toolycity.service.alerts.v1'
  )),
  partition_id integer NOT NULL CHECK (partition_id BETWEEN 0 AND 15),
  offset_value bigint NOT NULL CHECK (offset_value >= 0),
  broker_timestamp timestamptz NOT NULL,
  outcome text NOT NULL
    CHECK (outcome IN (
      'applied', 'stale', 'duplicate', 'conflict', 'expired_replay',
      'permanently_rejected'
    )),
  expires_at timestamptz NOT NULL,
  capacity_shard smallint NOT NULL
    REFERENCES toolycity.realtime_receipt_budget (shard_id),
  estimated_bytes integer NOT NULL DEFAULT 1024 CHECK (estimated_bytes = 1024),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CONSTRAINT realtime_event_receipt_scope_unique
    UNIQUE NULLS NOT DISTINCT (
      provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
      scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
      admission_purpose, capability, event_id, canonical_fingerprint
    ),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id),
  FOREIGN KEY (provider_id, feed_id, namespace_kind, namespace_value, dataset_id)
    REFERENCES toolycity.catalog_feed_identity_scope_dataset
      (provider_id, feed_id, namespace_kind, namespace_value, dataset_id),
  FOREIGN KEY (scope_region_id) REFERENCES toolycity.catalog_region (region_id),
  FOREIGN KEY (scope_network_id) REFERENCES toolycity.catalog_network (network_id),
  CHECK (
    (scope_mode IS NULL AND scope_mode_source_code IS NULL) OR
    (scope_mode = 'other' AND scope_mode_source_code IS NOT NULL) OR
    (scope_mode IN (
      'tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola',
      'funicular', 'trolleybus', 'unknown'
    ) AND scope_mode_source_code IS NULL)
  ),
  CHECK (
    (capability = 'vehicle_positions' AND family = 'VehicleObserved'
      AND topic = 'toolycity.vehicle.observed.v1') OR
    (capability = 'trip_updates' AND family = 'TripUpdated'
      AND topic = 'toolycity.trip.updated.v1') OR
    (capability = 'service_alerts' AND family = 'ServiceAlertUpdated'
      AND topic = 'toolycity.service.alerts.v1') OR
    outcome = 'conflict'
  )
);

CREATE UNIQUE INDEX realtime_event_receipt_transport_identity
  ON toolycity.realtime_event_receipt
    (provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
     scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
     admission_purpose, capability, event_id)
  NULLS NOT DISTINCT
  WHERE outcome <> 'conflict';

CREATE INDEX realtime_event_receipt_expiry
  ON toolycity.realtime_event_receipt (capacity_shard, expires_at);

CREATE TABLE toolycity.realtime_terminal_rejection (
  topic text COLLATE "C" NOT NULL
    CHECK (topic IN (
      'toolycity.vehicle.observed.v1',
      'toolycity.trip.updated.v1',
      'toolycity.service.alerts.v1'
    )),
  partition_id integer NOT NULL CHECK (partition_id BETWEEN 0 AND 15),
  offset_value bigint NOT NULL CHECK (offset_value >= 0),
  category text COLLATE "C" NOT NULL
    CHECK (category ~ '^[a-z][a-z0-9_]{0,47}$'),
  payload_digest text COLLATE "C" NOT NULL
    CHECK (payload_digest ~ '^[0-9a-f]{64}$'),
  broker_timestamp timestamptz,
  expires_at timestamptz NOT NULL,
  capacity_shard smallint NOT NULL
    REFERENCES toolycity.realtime_receipt_budget (shard_id),
  estimated_bytes integer NOT NULL DEFAULT 1024 CHECK (estimated_bytes = 1024),
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (topic, partition_id, offset_value)
);

CREATE INDEX realtime_terminal_rejection_expiry
  ON toolycity.realtime_terminal_rejection (capacity_shard, expires_at);

GRANT SELECT, INSERT, UPDATE, DELETE
  ON TABLE toolycity.realtime_projection_intent,
            toolycity.realtime_measurement_identity,
            toolycity.realtime_event_receipt,
            toolycity.realtime_terminal_rejection
  TO toolycity_app;
GRANT SELECT, UPDATE (retained_rows, retained_bytes)
  ON TABLE toolycity.realtime_receipt_budget TO toolycity_app;

CREATE OR REPLACE FUNCTION toolycity.ensure_realtime_vehicle_observation_partition(
  p_received_at timestamptz
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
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
  shared_lock_acquired boolean := false;
BEGIN
  IF p_received_at IS NULL OR NOT isfinite(p_received_at) THEN
    RAISE EXCEPTION 'invalid realtime observation timestamp'
      USING ERRCODE = '22023';
  END IF;
  IF p_received_at < transaction_timestamp() - interval '7 days'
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
  partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));

  IF partition_oid IS NULL THEN
    PERFORM pg_advisory_xact_lock(
      hashtextextended('toolycity:' || partition_name, 0)
    );
  ELSE
    SELECT pg_try_advisory_xact_lock_shared(
      hashtextextended('toolycity:' || partition_name, 0)
    ) INTO shared_lock_acquired;
    IF NOT shared_lock_acquired THEN
      PERFORM pg_advisory_xact_lock(
        hashtextextended('toolycity:' || partition_name, 0)
      );
    END IF;
  END IF;

  partition_oid := to_regclass(format('%I.%I', 'toolycity', partition_name));
  IF partition_oid IS NULL THEN
    IF shared_lock_acquired THEN
      RAISE EXCEPTION 'realtime observation partition changed during admission'
        USING ERRCODE = '40001';
    END IF;
    EXECUTE format(
      'CREATE TABLE IF NOT EXISTS toolycity.%I PARTITION OF toolycity.realtime_vehicle_observations FOR VALUES FROM (%L::timestamptz) TO (%L::timestamptz)',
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
