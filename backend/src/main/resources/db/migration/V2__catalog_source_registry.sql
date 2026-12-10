CREATE TABLE toolycity.catalog_region (
  region_id text COLLATE "C" PRIMARY KEY,
  name text
);

CREATE TABLE toolycity.catalog_city (
  city_id text COLLATE "C" PRIMARY KEY,
  region_id text COLLATE "C" NOT NULL,
  name text,
  CONSTRAINT catalog_city_region_fk
    FOREIGN KEY (region_id) REFERENCES toolycity.catalog_region (region_id)
);

CREATE TABLE toolycity.catalog_network (
  network_id text COLLATE "C" PRIMARY KEY,
  name text
);

CREATE TABLE toolycity.catalog_network_city (
  network_id text COLLATE "C" NOT NULL,
  city_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (network_id, city_id),
  FOREIGN KEY (network_id) REFERENCES toolycity.catalog_network (network_id),
  FOREIGN KEY (city_id) REFERENCES toolycity.catalog_city (city_id)
);

CREATE TABLE toolycity.catalog_provider (
  provider_id text COLLATE "C" PRIMARY KEY,
  name text,
  certification text NOT NULL
    CHECK (certification IN ('proposed', 'verified', 'rejected')),
  operational_state text NOT NULL
    CHECK (operational_state IN ('not_measured', 'healthy', 'degraded', 'unavailable', 'disabled')),
  region_coverage_kind text NOT NULL
    CHECK (region_coverage_kind IN ('provider_wide', 'unspecified', 'subset')),
  network_coverage_kind text NOT NULL
    CHECK (network_coverage_kind IN ('provider_wide', 'unspecified', 'subset'))
);

CREATE TABLE toolycity.catalog_provider_region_coverage (
  provider_id text COLLATE "C" NOT NULL,
  region_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, region_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id),
  FOREIGN KEY (region_id) REFERENCES toolycity.catalog_region (region_id)
);

CREATE TABLE toolycity.catalog_provider_network_coverage (
  provider_id text COLLATE "C" NOT NULL,
  network_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, network_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id),
  FOREIGN KEY (network_id) REFERENCES toolycity.catalog_network (network_id)
);

CREATE TABLE toolycity.catalog_provider_network (
  provider_id text COLLATE "C" NOT NULL,
  network_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, network_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id),
  FOREIGN KEY (network_id) REFERENCES toolycity.catalog_network (network_id)
);

CREATE TABLE toolycity.catalog_dataset (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  name text,
  source_format text NOT NULL
    CHECK (source_format IN ('gtfs_schedule', 'gtfs_realtime', 'json', 'other', 'unknown')),
  source_format_code text COLLATE "C",
  time_zone text,
  PRIMARY KEY (provider_id, dataset_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id),
  CHECK (
    (source_format = 'other' AND source_format_code IS NOT NULL)
    OR (source_format <> 'other' AND source_format_code IS NULL)
  )
);

CREATE TABLE toolycity.catalog_dataset_companion (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  companion_dataset_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, dataset_id, companion_dataset_id),
  CHECK (dataset_id <> companion_dataset_id),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, companion_dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id)
);

CREATE TABLE toolycity.catalog_identity_authority (
  provider_id text COLLATE "C" NOT NULL,
  authority_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, authority_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id)
);

CREATE TABLE toolycity.catalog_feed (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  feed_kind text NOT NULL
    CHECK (feed_kind IN ('static_schedule', 'vehicle_positions', 'trip_updates', 'service_alerts', 'combined_realtime', 'stop_departures', 'vehicle_occupancy', 'other')),
  feed_kind_code text COLLATE "C",
  source_format text NOT NULL
    CHECK (source_format IN ('gtfs_schedule', 'gtfs_realtime', 'json', 'other', 'unknown')),
  source_format_code text COLLATE "C",
  update_semantics text NOT NULL
    CHECK (update_semantics IN ('full_only', 'delta_only', 'full_and_delta', 'unknown', 'not_applicable')),
  delta_removal_support text
    CHECK (delta_removal_support IN ('supported', 'unsupported', 'unknown')),
  PRIMARY KEY (provider_id, feed_id),
  FOREIGN KEY (provider_id) REFERENCES toolycity.catalog_provider (provider_id),
  CHECK (
    (feed_kind = 'other' AND feed_kind_code IS NOT NULL)
    OR (feed_kind <> 'other' AND feed_kind_code IS NULL)
  ),
  CHECK (
    (source_format = 'other' AND source_format_code IS NOT NULL)
    OR (source_format <> 'other' AND source_format_code IS NULL)
  ),
  CHECK (
    (update_semantics IN ('delta_only', 'full_and_delta') AND delta_removal_support IS NOT NULL)
    OR (update_semantics NOT IN ('delta_only', 'full_and_delta') AND delta_removal_support IS NULL)
  )
);

CREATE TABLE toolycity.catalog_feed_identity_scope (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  scope_id bigint GENERATED ALWAYS AS IDENTITY,
  namespace_kind text NOT NULL CHECK (namespace_kind IN ('dataset', 'identity_authority')),
  namespace_value text COLLATE "C" NOT NULL,
  dataset_namespace_id text COLLATE "C",
  authority_namespace_id text COLLATE "C",
  PRIMARY KEY (provider_id, feed_id, scope_id),
  UNIQUE (provider_id, feed_id, scope_id, namespace_kind, namespace_value),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id),
  FOREIGN KEY (provider_id, dataset_namespace_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, authority_namespace_id)
    REFERENCES toolycity.catalog_identity_authority (provider_id, authority_id),
  CHECK (
    (namespace_kind = 'dataset'
      AND dataset_namespace_id IS NOT NULL
      AND authority_namespace_id IS NULL
      AND namespace_value = dataset_namespace_id)
    OR
    (namespace_kind = 'identity_authority'
      AND dataset_namespace_id IS NULL
      AND authority_namespace_id IS NOT NULL
      AND namespace_value = authority_namespace_id)
  )
);

CREATE TABLE toolycity.catalog_feed_identity_scope_dataset (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  scope_id bigint NOT NULL,
  namespace_kind text NOT NULL,
  namespace_value text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, feed_id, namespace_kind, namespace_value, dataset_id),
  FOREIGN KEY (provider_id, feed_id, scope_id, namespace_kind, namespace_value)
    REFERENCES toolycity.catalog_feed_identity_scope
      (provider_id, feed_id, scope_id, namespace_kind, namespace_value),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id)
);

CREATE TABLE toolycity.catalog_feed_identity_scope_role (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  scope_id bigint NOT NULL,
  reference_role text NOT NULL
    CHECK (reference_role IN ('agency', 'alert', 'direction', 'route', 'stop', 'trip', 'vehicle')),
  PRIMARY KEY (provider_id, feed_id, scope_id, reference_role),
  FOREIGN KEY (provider_id, feed_id, scope_id)
    REFERENCES toolycity.catalog_feed_identity_scope (provider_id, feed_id, scope_id)
);

CREATE TABLE toolycity.catalog_feed_capability (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  capability text NOT NULL
    CHECK (capability IN ('static_schedule', 'vehicle_positions', 'trip_updates', 'service_alerts', 'route_geometry', 'stop_departures', 'vehicle_occupancy')),
  support text NOT NULL CHECK (support IN ('supported', 'unsupported', 'unknown')),
  region_coverage_kind text NOT NULL
    CHECK (region_coverage_kind IN ('provider_wide', 'unspecified', 'subset')),
  mode_coverage_kind text NOT NULL
    CHECK (mode_coverage_kind IN ('provider_wide', 'unspecified', 'subset')),
  PRIMARY KEY (provider_id, feed_id, capability),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id)
);

CREATE TABLE toolycity.catalog_feed_capability_region (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  capability text NOT NULL,
  region_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, feed_id, capability, region_id),
  FOREIGN KEY (provider_id, feed_id, capability)
    REFERENCES toolycity.catalog_feed_capability (provider_id, feed_id, capability),
  FOREIGN KEY (region_id) REFERENCES toolycity.catalog_region (region_id)
);

CREATE TABLE toolycity.catalog_feed_capability_mode (
  provider_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  capability text NOT NULL,
  mode text NOT NULL
    CHECK (mode IN ('tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola', 'funicular', 'trolleybus', 'other', 'unknown')),
  mode_source_code text COLLATE "C",
  FOREIGN KEY (provider_id, feed_id, capability)
    REFERENCES toolycity.catalog_feed_capability (provider_id, feed_id, capability),
  CHECK (
    (mode = 'other' AND mode_source_code IS NOT NULL)
    OR (mode <> 'other' AND mode_source_code IS NULL)
  )
);

CREATE UNIQUE INDEX catalog_feed_capability_mode_identity_uq
  ON toolycity.catalog_feed_capability_mode
    (provider_id, feed_id, capability, mode, COALESCE(mode_source_code, ''));

REVOKE ALL ON TABLE
  toolycity.catalog_region,
  toolycity.catalog_city,
  toolycity.catalog_network,
  toolycity.catalog_network_city,
  toolycity.catalog_provider,
  toolycity.catalog_provider_region_coverage,
  toolycity.catalog_provider_network_coverage,
  toolycity.catalog_provider_network,
  toolycity.catalog_dataset,
  toolycity.catalog_dataset_companion,
  toolycity.catalog_identity_authority,
  toolycity.catalog_feed,
  toolycity.catalog_feed_identity_scope,
  toolycity.catalog_feed_identity_scope_dataset,
  toolycity.catalog_feed_identity_scope_role,
  toolycity.catalog_feed_capability,
  toolycity.catalog_feed_capability_region,
  toolycity.catalog_feed_capability_mode
FROM PUBLIC;

GRANT SELECT, INSERT ON TABLE
  toolycity.catalog_region,
  toolycity.catalog_city,
  toolycity.catalog_network
TO toolycity_app;
GRANT UPDATE (name) ON TABLE
  toolycity.catalog_region,
  toolycity.catalog_network
TO toolycity_app;
GRANT UPDATE (region_id, name) ON TABLE toolycity.catalog_city TO toolycity_app;
GRANT SELECT, INSERT ON TABLE
  toolycity.catalog_network_city,
  toolycity.catalog_provider,
  toolycity.catalog_provider_region_coverage,
  toolycity.catalog_provider_network_coverage,
  toolycity.catalog_provider_network,
  toolycity.catalog_dataset,
  toolycity.catalog_dataset_companion,
  toolycity.catalog_identity_authority,
  toolycity.catalog_feed,
  toolycity.catalog_feed_identity_scope,
  toolycity.catalog_feed_identity_scope_dataset,
  toolycity.catalog_feed_identity_scope_role,
  toolycity.catalog_feed_capability,
  toolycity.catalog_feed_capability_region,
  toolycity.catalog_feed_capability_mode
TO toolycity_app;
GRANT USAGE, SELECT ON SEQUENCE
  toolycity.catalog_feed_identity_scope_scope_id_seq
TO toolycity_app;
REVOKE ALL ON SEQUENCE
  toolycity.catalog_feed_identity_scope_scope_id_seq
FROM PUBLIC;
