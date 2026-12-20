ALTER TABLE toolycity.schedule_import_attempt
  ADD COLUMN region_id text COLLATE "C",
  ADD COLUMN network_id text COLLATE "C",
  ADD CONSTRAINT schedule_import_attempt_region_fk
    FOREIGN KEY (region_id) REFERENCES toolycity.catalog_region (region_id),
  ADD CONSTRAINT schedule_import_attempt_network_fk
    FOREIGN KEY (network_id) REFERENCES toolycity.catalog_network (network_id);
