ALTER TABLE toolycity.schedule_stop_area
  ADD COLUMN position geometry(Point, 4326)
    GENERATED ALWAYS AS (
      CASE
        WHEN latitude IS NULL THEN NULL
        ELSE ST_SetSRID(ST_MakePoint(longitude, latitude), 4326)
      END
    ) STORED;

ALTER TABLE toolycity.schedule_stop
  ADD COLUMN position geometry(Point, 4326)
    GENERATED ALWAYS AS (
      CASE
        WHEN latitude IS NULL THEN NULL
        ELSE ST_SetSRID(ST_MakePoint(longitude, latitude), 4326)
      END
    ) STORED;

ALTER TABLE toolycity.schedule_route_shape
  ADD COLUMN line_geometry geometry(LineString, 4326),
  ADD CONSTRAINT schedule_route_shape_geometry_check CHECK (
    line_geometry IS NULL OR (
      NOT ST_IsEmpty(line_geometry)
      AND ST_NDims(line_geometry) = 2
      AND ST_IsValid(line_geometry)
      AND ST_NPoints(line_geometry) >= 2
      AND ST_XMin(Box3D(line_geometry)) >= -180
      AND ST_XMax(Box3D(line_geometry)) <= 180
      AND ST_YMin(Box3D(line_geometry)) >= -90
      AND ST_YMax(Box3D(line_geometry)) <= 90
    )
  );

CREATE INDEX schedule_stop_position_gix
  ON toolycity.schedule_stop USING gist (position)
  WHERE position IS NOT NULL;
CREATE INDEX schedule_stop_position_geography_gix
  ON toolycity.schedule_stop USING gist ((position::geography))
  WHERE position IS NOT NULL;
CREATE INDEX schedule_stop_area_position_gix
  ON toolycity.schedule_stop_area USING gist (position)
  WHERE position IS NOT NULL;

DROP VIEW toolycity.schedule_stop_area_readable;
CREATE VIEW toolycity.schedule_stop_area_readable WITH (security_barrier = true) AS
  SELECT row.*
  FROM toolycity.schedule_stop_area AS row
  JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
  WHERE version.visibility_state IN ('ready', 'active', 'superseded');
GRANT SELECT ON TABLE toolycity.schedule_stop_area_readable TO toolycity_app;

DROP VIEW toolycity.schedule_stop_readable;
CREATE VIEW toolycity.schedule_stop_readable WITH (security_barrier = true) AS
  SELECT row.*
  FROM toolycity.schedule_stop AS row
  JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
  WHERE version.visibility_state IN ('ready', 'active', 'superseded');
GRANT SELECT ON TABLE toolycity.schedule_stop_readable TO toolycity_app;

DROP VIEW toolycity.schedule_route_shape_readable;
CREATE VIEW toolycity.schedule_route_shape_readable WITH (security_barrier = true) AS
  SELECT row.*
  FROM toolycity.schedule_route_shape AS row
  JOIN toolycity.schedule_version AS version USING (provider_id, dataset_id, version_id)
  WHERE version.visibility_state IN ('ready', 'active', 'superseded');
GRANT SELECT ON TABLE toolycity.schedule_route_shape_readable TO toolycity_app;
