CREATE INDEX schedule_stop_time_public_departure_ix
  ON toolycity.schedule_stop_time (
    provider_id,
    dataset_id,
    version_id,
    stop_id,
    (COALESCE(departure_seconds, arrival_seconds)),
    trip_id,
    sequence
  )
  INCLUDE (pickup_rule);

CREATE INDEX schedule_trip_public_route_variant_ix
  ON toolycity.schedule_trip (
    provider_id,
    dataset_id,
    version_id,
    route_id,
    direction_id,
    shape_id
  );
