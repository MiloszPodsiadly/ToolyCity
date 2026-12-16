ALTER TABLE toolycity.schedule_version
  ADD COLUMN visibility_state text NOT NULL DEFAULT 'staging'
    CHECK (visibility_state IN ('staging', 'ready', 'active', 'superseded', 'failed')),
  ADD COLUMN content_identity bytea
    CHECK (content_identity IS NULL OR octet_length(content_identity) = 32),
  ADD COLUMN materializing_attempt_id uuid,
  ADD COLUMN activated_for_service_date date,
  ADD COLUMN activation_revision bigint CHECK (activation_revision IS NULL OR activation_revision > 0),
  ADD CONSTRAINT schedule_version_activation_fields_ck CHECK (
    (activated_for_service_date IS NULL) = (activation_revision IS NULL)
    AND (visibility_state IN ('active', 'superseded')) = (activated_for_service_date IS NOT NULL)
  );

CREATE TABLE toolycity.schedule_import_attempt (
  attempt_id uuid PRIMARY KEY,
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  requested_version_id text COLLATE "C" NOT NULL,
  feed_id text COLLATE "C" NOT NULL,
  admission_purpose text NOT NULL CHECK (admission_purpose IN ('production', 'controlled_validation')),
  source_version_label text,
  published_at timestamptz,
  retrieved_at timestamptz,
  effective_start date,
  effective_end date,
  time_zone_id text,
  state text NOT NULL CHECK (state IN ('staging', 'ready', 'active', 'superseded', 'failed')),
  phase text NOT NULL CHECK (phase IN ('staging', 'validating', 'materializing', 'complete')),
  record_count bigint NOT NULL DEFAULT 0 CHECK (record_count >= 0),
  sql_row_count bigint NOT NULL DEFAULT 0 CHECK (sql_row_count >= 0),
  estimated_bytes bigint NOT NULL DEFAULT 0 CHECK (estimated_bytes >= 0),
  content_identity bytea CHECK (content_identity IS NULL OR octet_length(content_identity) = 32),
  content_version_id text COLLATE "C",
  failure_code text CHECK (failure_code IN ('provider_error', 'stream_error', 'limit_exceeded', 'invalid_schedule', 'empty_schedule', 'content_conflict', 'storage_rejected', 'interrupted')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, feed_id)
    REFERENCES toolycity.catalog_feed (provider_id, feed_id),
  FOREIGN KEY (provider_id, dataset_id, content_version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  CHECK (effective_start IS NULL OR effective_end IS NULL OR effective_start <= effective_end),
  CHECK ((state = 'failed') = (failure_code IS NOT NULL)),
  CHECK (state <> 'active' OR content_version_id IS NOT NULL),
  CHECK (state NOT IN ('ready', 'active', 'superseded') OR
    (content_version_id IS NOT NULL AND content_identity IS NOT NULL)),
  UNIQUE (attempt_id, provider_id, dataset_id, requested_version_id),
  UNIQUE (attempt_id, provider_id, dataset_id, content_version_id)
);

CREATE UNIQUE INDEX schedule_import_attempt_one_active_uq
  ON toolycity.schedule_import_attempt (provider_id, dataset_id)
  WHERE state = 'active';
CREATE UNIQUE INDEX schedule_import_attempt_one_staging_version_uq
  ON toolycity.schedule_import_attempt (provider_id, dataset_id, requested_version_id)
  WHERE state = 'staging';

ALTER TABLE toolycity.schedule_version
  ADD CONSTRAINT schedule_version_materializing_attempt_fk
  FOREIGN KEY (materializing_attempt_id, provider_id, dataset_id, version_id)
  REFERENCES toolycity.schedule_import_attempt
    (attempt_id, provider_id, dataset_id, requested_version_id);

CREATE UNIQUE INDEX schedule_version_one_active_per_dataset_uq
  ON toolycity.schedule_version (provider_id, dataset_id)
  WHERE visibility_state = 'active';
CREATE UNIQUE INDEX schedule_version_activation_order_uq
  ON toolycity.schedule_version (provider_id, dataset_id, activation_revision)
  WHERE activation_revision IS NOT NULL;
CREATE UNIQUE INDEX schedule_version_content_identity_uq
  ON toolycity.schedule_version (provider_id, dataset_id, content_identity)
  WHERE content_identity IS NOT NULL AND visibility_state IN ('ready', 'active', 'superseded');

CREATE TABLE toolycity.schedule_dataset_control (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  active_version_id text COLLATE "C",
  active_attempt_id uuid,
  active_service_date date,
  revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (provider_id, dataset_id),
  FOREIGN KEY (provider_id, dataset_id)
    REFERENCES toolycity.catalog_dataset (provider_id, dataset_id),
  FOREIGN KEY (provider_id, dataset_id, active_version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id),
  FOREIGN KEY (active_attempt_id, provider_id, dataset_id, active_version_id)
    REFERENCES toolycity.schedule_import_attempt
      (attempt_id, provider_id, dataset_id, content_version_id),
  CHECK ((active_version_id IS NULL AND active_attempt_id IS NULL AND active_service_date IS NULL)
    OR (active_version_id IS NOT NULL AND active_attempt_id IS NOT NULL AND active_service_date IS NOT NULL))
);

CREATE TABLE toolycity.schedule_import_staged_agency (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  agency_id text COLLATE "C" NOT NULL,
  name text,
  time_zone_id text,
  UNIQUE (attempt_id, agency_id)
);

CREATE TABLE toolycity.schedule_import_staged_operator (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  operator_id text COLLATE "C" NOT NULL,
  name text,
  UNIQUE (attempt_id, operator_id)
);

CREATE TABLE toolycity.schedule_import_staged_route (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  route_id text COLLATE "C" NOT NULL,
  name text,
  short_name text,
  mode text NOT NULL CHECK (mode IN ('tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola', 'funicular', 'trolleybus', 'other', 'unknown')),
  mode_source_code text COLLATE "C",
  direction_id text COLLATE "C",
  agency_id text COLLATE "C",
  CHECK ((mode = 'other' AND mode_source_code IS NOT NULL) OR (mode <> 'other' AND mode_source_code IS NULL)),
  UNIQUE (attempt_id, route_id)
);

CREATE TABLE toolycity.schedule_import_staged_stop_area (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  stop_area_id text COLLATE "C" NOT NULL,
  name text,
  latitude double precision,
  longitude double precision,
  CHECK ((latitude IS NULL) = (longitude IS NULL)),
  CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
  CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180),
  UNIQUE (attempt_id, stop_area_id)
);

CREATE TABLE toolycity.schedule_import_staged_stop (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  stop_id text COLLATE "C" NOT NULL,
  name text,
  latitude double precision,
  longitude double precision,
  parent_area_id text COLLATE "C",
  wheelchair_boarding text CHECK (wheelchair_boarding IN ('accessible', 'not_accessible', 'inherited', 'unknown', 'other')),
  wheelchair_boarding_code text COLLATE "C",
  CHECK ((latitude IS NULL) = (longitude IS NULL)),
  CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
  CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180),
  CHECK ((wheelchair_boarding = 'other' AND wheelchair_boarding_code IS NOT NULL) OR (wheelchair_boarding IS DISTINCT FROM 'other' AND wheelchair_boarding_code IS NULL)),
  UNIQUE (attempt_id, stop_id)
);

CREATE TABLE toolycity.schedule_import_staged_calendar (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  service_id text COLLATE "C" NOT NULL,
  UNIQUE (attempt_id, service_id)
);

CREATE TABLE toolycity.schedule_import_staged_calendar_weekly (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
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
  CHECK (start_date <= end_date),
  UNIQUE (attempt_id, service_id)
);

CREATE TABLE toolycity.schedule_import_staged_calendar_exception (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  service_id text COLLATE "C" NOT NULL,
  service_date date NOT NULL,
  exception_kind text NOT NULL CHECK (exception_kind IN ('added', 'removed')),
  UNIQUE (attempt_id, service_id, service_date)
);

CREATE TABLE toolycity.schedule_import_staged_shape (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  shape_id text COLLATE "C" NOT NULL,
  UNIQUE (attempt_id, shape_id)
);

CREATE TABLE toolycity.schedule_import_staged_shape_point (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  shape_id text COLLATE "C" NOT NULL,
  sequence bigint NOT NULL CHECK (sequence >= 0),
  latitude double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  distance double precision CHECK (distance IS NULL OR (distance >= 0 AND distance < 'Infinity'::double precision)),
  distance_unit text CHECK (distance_unit IN ('metres', 'kilometres', 'unknown')),
  distance_unit_code text COLLATE "C",
  CHECK ((distance IS NULL AND distance_unit IS NULL AND distance_unit_code IS NULL) OR (distance IS NOT NULL AND ((distance_unit IN ('metres', 'kilometres') AND distance_unit_code IS NULL) OR (distance_unit = 'unknown' AND distance_unit_code IS NOT NULL)))),
  UNIQUE (attempt_id, shape_id, sequence)
);

CREATE TABLE toolycity.schedule_import_staged_trip (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  trip_id text COLLATE "C" NOT NULL,
  route_id text COLLATE "C" NOT NULL,
  service_id text COLLATE "C" NOT NULL,
  direction_id text COLLATE "C",
  headsign text,
  shape_id text COLLATE "C",
  schedule_timezone_evidence text,
  UNIQUE (attempt_id, trip_id)
);

CREATE TABLE toolycity.schedule_import_staged_stop_time (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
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
  CHECK (arrival_seconds IS NULL OR departure_seconds IS NULL OR arrival_seconds <= departure_seconds),
  CHECK ((pickup_rule = 'other' AND pickup_rule_code IS NOT NULL) OR (pickup_rule IS DISTINCT FROM 'other' AND pickup_rule_code IS NULL)),
  CHECK ((drop_off_rule = 'other' AND drop_off_rule_code IS NOT NULL) OR (drop_off_rule IS DISTINCT FROM 'other' AND drop_off_rule_code IS NULL)),
  UNIQUE (attempt_id, trip_id, sequence)
);

CREATE TABLE toolycity.schedule_import_staged_frequency (
  row_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  trip_id text COLLATE "C" NOT NULL,
  window_sequence bigint NOT NULL CHECK (window_sequence >= 0),
  start_seconds bigint NOT NULL CHECK (start_seconds >= 0),
  end_seconds bigint NOT NULL CHECK (end_seconds >= 0),
  headway_seconds bigint NOT NULL CHECK (headway_seconds > 0),
  semantics text NOT NULL CHECK (semantics IN ('headway_based', 'exact_headway_schedule')),
  CHECK (start_seconds < end_seconds),
  UNIQUE (attempt_id, trip_id, window_sequence)
);

CREATE TABLE toolycity.schedule_import_record_identity (
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  record_kind text COLLATE "C" NOT NULL CHECK (record_kind IN ('agency', 'operator', 'route', 'stop_area', 'stop', 'calendar', 'shape', 'trip')),
  source_id text COLLATE "C" NOT NULL,
  record_identity bytea NOT NULL CHECK (octet_length(record_identity) = 32),
  PRIMARY KEY (attempt_id, record_kind, source_id)
);

CREATE TABLE toolycity.schedule_import_materialization (
  attempt_id uuid NOT NULL REFERENCES toolycity.schedule_import_attempt (attempt_id),
  table_name text COLLATE "C" NOT NULL CHECK (table_name IN ('agency', 'operator', 'route', 'stop_area', 'stop', 'calendar', 'calendar_weekly', 'calendar_exception', 'shape', 'shape_point', 'trip', 'stop_time', 'frequency')),
  last_row_id bigint NOT NULL DEFAULT 0 CHECK (last_row_id >= 0),
  PRIMARY KEY (attempt_id, table_name)
);

CREATE INDEX schedule_import_staged_agency_attempt_order_ix ON toolycity.schedule_import_staged_agency (attempt_id, row_id);
CREATE INDEX schedule_import_staged_operator_attempt_order_ix ON toolycity.schedule_import_staged_operator (attempt_id, row_id);
CREATE INDEX schedule_import_staged_route_attempt_order_ix ON toolycity.schedule_import_staged_route (attempt_id, row_id);
CREATE INDEX schedule_import_staged_stop_area_attempt_order_ix ON toolycity.schedule_import_staged_stop_area (attempt_id, row_id);
CREATE INDEX schedule_import_staged_stop_attempt_order_ix ON toolycity.schedule_import_staged_stop (attempt_id, row_id);
CREATE INDEX schedule_import_staged_calendar_attempt_order_ix ON toolycity.schedule_import_staged_calendar (attempt_id, row_id);
CREATE INDEX schedule_import_staged_calendar_weekly_attempt_order_ix ON toolycity.schedule_import_staged_calendar_weekly (attempt_id, row_id);
CREATE INDEX schedule_import_staged_calendar_exception_attempt_order_ix ON toolycity.schedule_import_staged_calendar_exception (attempt_id, row_id);
CREATE INDEX schedule_import_staged_shape_attempt_order_ix ON toolycity.schedule_import_staged_shape (attempt_id, row_id);
CREATE INDEX schedule_import_staged_shape_point_attempt_order_ix ON toolycity.schedule_import_staged_shape_point (attempt_id, row_id);
CREATE INDEX schedule_import_staged_trip_attempt_order_ix ON toolycity.schedule_import_staged_trip (attempt_id, row_id);
CREATE INDEX schedule_import_staged_stop_time_attempt_order_ix ON toolycity.schedule_import_staged_stop_time (attempt_id, row_id);
CREATE INDEX schedule_import_staged_frequency_attempt_order_ix ON toolycity.schedule_import_staged_frequency (attempt_id, row_id);

CREATE FUNCTION toolycity.guard_schedule_content_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, toolycity AS $$
DECLARE
  version_state text;
BEGIN
  SELECT visibility_state INTO version_state
  FROM toolycity.schedule_version
  WHERE provider_id = COALESCE(NEW.provider_id, OLD.provider_id)
    AND dataset_id = COALESCE(NEW.dataset_id, OLD.dataset_id)
    AND version_id = COALESCE(NEW.version_id, OLD.version_id)
  FOR UPDATE;
  IF version_state IS DISTINCT FROM 'staging' THEN
    RAISE EXCEPTION 'schedule version is immutable outside staging'
      USING ERRCODE = '23503';
  END IF;
  IF TG_OP = 'DELETE' OR TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'schedule content rows are append-only during staging'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END;
$$;

DO $$
DECLARE
  table_name text;
BEGIN
  FOREACH table_name IN ARRAY ARRAY[
    'schedule_agency', 'schedule_operator', 'schedule_route',
    'schedule_stop_area', 'schedule_stop', 'schedule_service_calendar',
    'schedule_calendar_weekly', 'schedule_calendar_exception',
    'schedule_route_shape', 'schedule_shape_point', 'schedule_trip',
    'schedule_stop_time', 'schedule_frequency_window'
  ] LOOP
    EXECUTE format(
      'CREATE TRIGGER %I_guard_write BEFORE INSERT OR UPDATE OR DELETE ON toolycity.%I FOR EACH ROW EXECUTE FUNCTION toolycity.guard_schedule_content_write()',
      table_name, table_name
    );
  END LOOP;
END;
$$;

CREATE FUNCTION toolycity.guard_schedule_stage_write() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, toolycity AS $$
DECLARE
  attempt_state text;
BEGIN
  SELECT state INTO attempt_state
  FROM toolycity.schedule_import_attempt
  WHERE attempt_id = COALESCE(NEW.attempt_id, OLD.attempt_id)
  FOR UPDATE;
  IF attempt_state IS DISTINCT FROM 'staging' THEN
    RAISE EXCEPTION 'schedule import attempt is not staging'
      USING ERRCODE = '23503';
  END IF;
  IF TG_OP = 'DELETE' OR TG_OP = 'UPDATE' THEN
    RAISE EXCEPTION 'schedule import staging rows are append-only'
      USING ERRCODE = '23503';
  END IF;
  RETURN NEW;
END;
$$;

DO $$
DECLARE
  table_name text;
BEGIN
  FOREACH table_name IN ARRAY ARRAY[
    'schedule_import_staged_agency', 'schedule_import_staged_operator',
    'schedule_import_staged_route', 'schedule_import_staged_stop_area',
    'schedule_import_staged_stop', 'schedule_import_staged_calendar',
    'schedule_import_staged_calendar_weekly',
    'schedule_import_staged_calendar_exception', 'schedule_import_staged_shape',
    'schedule_import_staged_shape_point', 'schedule_import_staged_trip',
    'schedule_import_staged_stop_time', 'schedule_import_staged_frequency',
    'schedule_import_record_identity'
  ] LOOP
    EXECUTE format(
      'CREATE TRIGGER %I_guard_write BEFORE INSERT OR UPDATE OR DELETE ON toolycity.%I FOR EACH ROW EXECUTE FUNCTION toolycity.guard_schedule_stage_write()',
      table_name, table_name
    );
  END LOOP;
END;
$$;

CREATE VIEW toolycity.schedule_version_readable WITH (security_barrier = true) AS
  SELECT * FROM toolycity.schedule_version WHERE visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_agency_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_agency AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_operator_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_operator AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_route_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_route AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_stop_area_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_stop_area AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_stop_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_stop AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_service_calendar_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_service_calendar AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_calendar_weekly_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_calendar_weekly AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_calendar_exception_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_calendar_exception AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_route_shape_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_route_shape AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_shape_point_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_shape_point AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_trip_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_trip AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_stop_time_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_stop_time AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');
CREATE VIEW toolycity.schedule_frequency_window_readable WITH (security_barrier = true) AS
  SELECT row.* FROM toolycity.schedule_frequency_window AS row JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id) WHERE version.visibility_state IN ('ready', 'active', 'superseded');

REVOKE SELECT ON TABLE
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
FROM toolycity_app;

GRANT SELECT ON TABLE
  toolycity.schedule_version_readable,
  toolycity.schedule_agency_readable,
  toolycity.schedule_operator_readable,
  toolycity.schedule_route_readable,
  toolycity.schedule_stop_area_readable,
  toolycity.schedule_stop_readable,
  toolycity.schedule_service_calendar_readable,
  toolycity.schedule_calendar_weekly_readable,
  toolycity.schedule_calendar_exception_readable,
  toolycity.schedule_route_shape_readable,
  toolycity.schedule_shape_point_readable,
  toolycity.schedule_trip_readable,
  toolycity.schedule_stop_time_readable,
  toolycity.schedule_frequency_window_readable
TO toolycity_app;

GRANT SELECT, INSERT, UPDATE ON TABLE
  toolycity.schedule_import_attempt,
  toolycity.schedule_dataset_control,
  toolycity.schedule_import_staged_agency,
  toolycity.schedule_import_staged_operator,
  toolycity.schedule_import_staged_route,
  toolycity.schedule_import_staged_stop_area,
  toolycity.schedule_import_staged_stop,
  toolycity.schedule_import_staged_calendar,
  toolycity.schedule_import_staged_calendar_weekly,
  toolycity.schedule_import_staged_calendar_exception,
  toolycity.schedule_import_staged_shape,
  toolycity.schedule_import_staged_shape_point,
  toolycity.schedule_import_staged_trip,
  toolycity.schedule_import_staged_stop_time,
  toolycity.schedule_import_staged_frequency,
  toolycity.schedule_import_record_identity,
  toolycity.schedule_import_materialization
TO toolycity_app;

GRANT UPDATE (visibility_state, content_identity, materializing_attempt_id)
  ON TABLE toolycity.schedule_version TO toolycity_app;
GRANT SELECT (provider_id, dataset_id, version_id, visibility_state, materializing_attempt_id,
              content_identity, effective_start, effective_end, time_zone_id,
              activated_for_service_date, activation_revision)
  ON TABLE toolycity.schedule_version TO toolycity_app;
GRANT UPDATE (activated_for_service_date, activation_revision)
  ON TABLE toolycity.schedule_version TO toolycity_app;
GRANT UPDATE (active_version_id, active_attempt_id, active_service_date, revision, updated_at)
  ON TABLE toolycity.schedule_dataset_control TO toolycity_app;
GRANT USAGE, SELECT ON SEQUENCE
  toolycity.schedule_import_staged_agency_row_id_seq,
  toolycity.schedule_import_staged_operator_row_id_seq,
  toolycity.schedule_import_staged_route_row_id_seq,
  toolycity.schedule_import_staged_stop_area_row_id_seq,
  toolycity.schedule_import_staged_stop_row_id_seq,
  toolycity.schedule_import_staged_calendar_row_id_seq,
  toolycity.schedule_import_staged_calendar_weekly_row_id_seq,
  toolycity.schedule_import_staged_calendar_exception_row_id_seq,
  toolycity.schedule_import_staged_shape_row_id_seq,
  toolycity.schedule_import_staged_shape_point_row_id_seq,
  toolycity.schedule_import_staged_trip_row_id_seq,
  toolycity.schedule_import_staged_stop_time_row_id_seq,
  toolycity.schedule_import_staged_frequency_row_id_seq
TO toolycity_app;
