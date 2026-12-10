CREATE TABLE toolycity.schedule_version (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  source_version_label text,
  published_at timestamptz,
  retrieved_at timestamptz,
  effective_start date,
  effective_end date,
  time_zone_id text,
  PRIMARY KEY (provider_id, dataset_id, version_id),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  CHECK (effective_start IS NULL OR effective_end IS NULL OR effective_start <= effective_end)
);

CREATE TABLE toolycity.schedule_agency (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  agency_id text COLLATE "C" NOT NULL,
  name text,
  time_zone_id text,
  PRIMARY KEY (provider_id, dataset_id, version_id, agency_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id)
);

CREATE TABLE toolycity.schedule_operator (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  operator_id text COLLATE "C" NOT NULL,
  name text,
  PRIMARY KEY (provider_id, dataset_id, version_id, operator_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id)
);

CREATE TABLE toolycity.schedule_route (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  route_id text COLLATE "C" NOT NULL,
  name text,
  short_name text,
  mode text NOT NULL CHECK (mode IN ('tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola', 'funicular', 'trolleybus', 'other', 'unknown')),
  mode_source_code text COLLATE "C",
  direction_id text COLLATE "C",
  agency_id text COLLATE "C",
  PRIMARY KEY (provider_id, dataset_id, version_id, route_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, agency_id)
    REFERENCES toolycity.schedule_agency (provider_id, dataset_id, version_id, agency_id),
  CHECK ((mode = 'other' AND mode_source_code IS NOT NULL) OR (mode <> 'other' AND mode_source_code IS NULL))
);

CREATE TABLE toolycity.schedule_stop_area (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  stop_area_id text COLLATE "C" NOT NULL,
  name text,
  latitude double precision,
  longitude double precision,
  PRIMARY KEY (provider_id, dataset_id, version_id, stop_area_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  CHECK ((latitude IS NULL) = (longitude IS NULL)),
  CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
  CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180)
);

CREATE TABLE toolycity.schedule_stop (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  stop_id text COLLATE "C" NOT NULL,
  name text,
  latitude double precision,
  longitude double precision,
  parent_area_id text COLLATE "C",
  wheelchair_boarding text CHECK (wheelchair_boarding IN ('accessible', 'not_accessible', 'inherited', 'unknown', 'other')),
  wheelchair_boarding_code text COLLATE "C",
  PRIMARY KEY (provider_id, dataset_id, version_id, stop_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, parent_area_id)
    REFERENCES toolycity.schedule_stop_area (provider_id, dataset_id, version_id, stop_area_id),
  CHECK ((latitude IS NULL) = (longitude IS NULL)),
  CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
  CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180),
  CHECK ((wheelchair_boarding = 'other' AND wheelchair_boarding_code IS NOT NULL) OR (wheelchair_boarding IS DISTINCT FROM 'other' AND wheelchair_boarding_code IS NULL))
);

CREATE TABLE toolycity.schedule_service_calendar (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, dataset_id, version_id, service_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id)
);

CREATE TABLE toolycity.schedule_calendar_weekly (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  start_date date NOT NULL,
  end_date date NOT NULL,
  monday boolean NOT NULL,
  tuesday boolean NOT NULL,
  wednesday boolean NOT NULL,
  thursday boolean NOT NULL,
  friday boolean NOT NULL,
  saturday boolean NOT NULL,
  sunday boolean NOT NULL,
  PRIMARY KEY (provider_id, dataset_id, version_id, service_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, service_id)
    REFERENCES toolycity.schedule_service_calendar (provider_id, dataset_id, version_id, service_id),
  CHECK (start_date <= end_date)
);

CREATE TABLE toolycity.schedule_calendar_exception (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  service_date date NOT NULL,
  exception_kind text NOT NULL CHECK (exception_kind IN ('added', 'removed')),
  PRIMARY KEY (provider_id, dataset_id, version_id, service_id, service_date),
  FOREIGN KEY (provider_id, dataset_id, version_id, service_id)
    REFERENCES toolycity.schedule_service_calendar (provider_id, dataset_id, version_id, service_id)
);

CREATE TABLE toolycity.schedule_route_shape (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  shape_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (provider_id, dataset_id, version_id, shape_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id)
);

CREATE TABLE toolycity.schedule_shape_point (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  shape_id text COLLATE "C" NOT NULL,
  sequence bigint NOT NULL CHECK (sequence >= 0),
  latitude double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  distance double precision CHECK (distance IS NULL OR (distance >= 0 AND distance < 'Infinity'::double precision)),
  distance_unit text CHECK (distance_unit IN ('metres', 'kilometres', 'unknown')),
  distance_unit_code text COLLATE "C",
  PRIMARY KEY (provider_id, dataset_id, version_id, shape_id, sequence),
  FOREIGN KEY (provider_id, dataset_id, version_id, shape_id)
    REFERENCES toolycity.schedule_route_shape (provider_id, dataset_id, version_id, shape_id),
  CHECK ((distance IS NULL AND distance_unit IS NULL AND distance_unit_code IS NULL) OR (distance IS NOT NULL AND ((distance_unit IN ('metres', 'kilometres') AND distance_unit_code IS NULL) OR (distance_unit = 'unknown' AND distance_unit_code IS NOT NULL))))
);

CREATE TABLE toolycity.schedule_trip (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  route_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  direction_id text COLLATE "C",
  headsign text,
  shape_id text COLLATE "C",
  PRIMARY KEY (provider_id, dataset_id, version_id, trip_id),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, route_id)
    REFERENCES toolycity.schedule_route (provider_id, dataset_id, version_id, route_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, service_id)
    REFERENCES toolycity.schedule_service_calendar (provider_id, dataset_id, version_id, service_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, shape_id)
    REFERENCES toolycity.schedule_route_shape (provider_id, dataset_id, version_id, shape_id)
);

CREATE TABLE toolycity.schedule_stop_time (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  sequence bigint NOT NULL CHECK (sequence >= 0),
  stop_id text COLLATE "C" NOT NULL,
  arrival_seconds bigint CHECK (arrival_seconds IS NULL OR arrival_seconds >= 0),
  departure_seconds bigint CHECK (departure_seconds IS NULL OR departure_seconds >= 0),
  timepoint_precision text CHECK (timepoint_precision IN ('exact', 'approximate')),
  pickup_rule text CHECK (pickup_rule IN ('regular', 'not_available', 'arrange_by_phone', 'coordinate_with_driver', 'unknown', 'other')),
  pickup_rule_code text COLLATE "C",
  drop_off_rule text CHECK (drop_off_rule IN ('regular', 'not_available', 'arrange_by_phone', 'coordinate_with_driver', 'unknown', 'other')),
  drop_off_rule_code text COLLATE "C",
  PRIMARY KEY (provider_id, dataset_id, version_id, trip_id, sequence),
  FOREIGN KEY (provider_id, dataset_id, version_id, trip_id)
    REFERENCES toolycity.schedule_trip (provider_id, dataset_id, version_id, trip_id),
  FOREIGN KEY (provider_id, dataset_id, version_id, stop_id)
    REFERENCES toolycity.schedule_stop (provider_id, dataset_id, version_id, stop_id),
  CHECK (arrival_seconds IS NULL OR departure_seconds IS NULL OR arrival_seconds <= departure_seconds),
  CHECK ((pickup_rule = 'other' AND pickup_rule_code IS NOT NULL) OR (pickup_rule IS DISTINCT FROM 'other' AND pickup_rule_code IS NULL)),
  CHECK ((drop_off_rule = 'other' AND drop_off_rule_code IS NOT NULL) OR (drop_off_rule IS DISTINCT FROM 'other' AND drop_off_rule_code IS NULL))
);

CREATE TABLE toolycity.schedule_frequency_window (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  trip_id text COLLATE "C" NOT NULL,
  window_sequence bigint NOT NULL CHECK (window_sequence >= 0),
  start_seconds bigint NOT NULL CHECK (start_seconds >= 0),
  end_seconds bigint NOT NULL CHECK (end_seconds >= 0),
  headway_seconds bigint NOT NULL CHECK (headway_seconds > 0),
  semantics text NOT NULL CHECK (semantics IN ('headway_based', 'exact_headway_schedule')),
  PRIMARY KEY (provider_id, dataset_id, version_id, trip_id, window_sequence),
  FOREIGN KEY (provider_id, dataset_id, version_id, trip_id)
    REFERENCES toolycity.schedule_trip (provider_id, dataset_id, version_id, trip_id),
  CHECK (start_seconds < end_seconds)
);

REVOKE ALL ON TABLE
  toolycity.schedule_version,
  toolycity.schedule_agency,
  toolycity.schedule_operator,
  toolycity.schedule_route,
  toolycity.schedule_stop_area,
  toolycity.schedule_stop,
  toolycity.schedule_service_calendar,
  toolycity.schedule_calendar_weekly,
  toolycity.schedule_calendar_exception,
  toolycity.schedule_route_shape,
  toolycity.schedule_shape_point,
  toolycity.schedule_trip,
  toolycity.schedule_stop_time,
  toolycity.schedule_frequency_window
FROM PUBLIC;

GRANT SELECT, INSERT ON TABLE
  toolycity.schedule_version,
  toolycity.schedule_agency,
  toolycity.schedule_operator,
  toolycity.schedule_route,
  toolycity.schedule_stop_area,
  toolycity.schedule_stop,
  toolycity.schedule_service_calendar,
  toolycity.schedule_calendar_weekly,
  toolycity.schedule_calendar_exception,
  toolycity.schedule_route_shape,
  toolycity.schedule_shape_point,
  toolycity.schedule_trip,
  toolycity.schedule_stop_time,
  toolycity.schedule_frequency_window
TO toolycity_app;
