ALTER TABLE toolycity.realtime_typed_feed_state
  ADD COLUMN scope_region_id text COLLATE "C",
  ADD COLUMN scope_network_id text COLLATE "C",
  ADD COLUMN scope_mode text,
  ADD COLUMN scope_mode_source_code text COLLATE "C",
  ADD COLUMN scope_ambiguous boolean NOT NULL DEFAULT true,
  ADD CONSTRAINT realtime_typed_feed_state_scope_region_fk
    FOREIGN KEY (scope_region_id)
    REFERENCES toolycity.catalog_region (region_id),
  ADD CONSTRAINT realtime_typed_feed_state_scope_network_fk
    FOREIGN KEY (scope_network_id)
    REFERENCES toolycity.catalog_network (network_id),
  ADD CONSTRAINT realtime_typed_feed_state_scope_mode_check CHECK (
    (scope_mode IS NULL AND scope_mode_source_code IS NULL) OR
    (scope_mode = 'other' AND scope_mode_source_code IS NOT NULL) OR
    (scope_mode IN (
      'tram', 'metro', 'rail', 'bus', 'ferry', 'cable_car', 'gondola',
      'funicular', 'trolleybus', 'unknown'
    ) AND scope_mode_source_code IS NULL)
  );
