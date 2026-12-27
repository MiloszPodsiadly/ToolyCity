ALTER TABLE toolycity.schedule_version
  ADD COLUMN source_uri text,
  ADD COLUMN source_archive_sha256 text,
  ADD COLUMN attributions_csv text,
  ADD COLUMN licenses_csv text,
  ADD CONSTRAINT schedule_version_source_uri_https_ck
    CHECK (source_uri IS NULL OR source_uri LIKE 'https://%'),
  ADD CONSTRAINT schedule_version_archive_sha256_ck
    CHECK (source_archive_sha256 IS NULL OR source_archive_sha256 ~ '^[a-f0-9]{64}$'),
  ADD CONSTRAINT schedule_version_attributions_size_ck
    CHECK (attributions_csv IS NULL OR octet_length(attributions_csv) <= 65536),
  ADD CONSTRAINT schedule_version_licenses_size_ck
    CHECK (licenses_csv IS NULL OR octet_length(licenses_csv) <= 65536);

CREATE TABLE toolycity.schedule_version_source_terms (
  provider_id text COLLATE "C" NOT NULL,
  dataset_id text COLLATE "C" NOT NULL,
  version_id text COLLATE "C" NOT NULL,
  term_ordinal integer NOT NULL CHECK (term_ordinal >= 0 AND term_ordinal < 16),
  terms_uri text NOT NULL CHECK (terms_uri LIKE 'https://%'),
  applies_to text NOT NULL CHECK (length(applies_to) BETWEEN 1 AND 128),
  terms_version text,
  publisher_declared boolean NOT NULL,
  PRIMARY KEY (provider_id, dataset_id, version_id, term_ordinal),
  FOREIGN KEY (provider_id, dataset_id, version_id)
    REFERENCES toolycity.schedule_version (provider_id, dataset_id, version_id)
    ON DELETE CASCADE,
  CHECK (terms_version IS NULL OR length(terms_version) BETWEEN 1 AND 128)
);

CREATE TRIGGER schedule_version_source_terms_guard_write
BEFORE INSERT OR UPDATE OR DELETE
ON toolycity.schedule_version_source_terms
FOR EACH ROW EXECUTE FUNCTION toolycity.guard_schedule_content_write();

CREATE OR REPLACE VIEW toolycity.schedule_version_readable
  WITH (security_barrier = true) AS
SELECT version.*
FROM toolycity.schedule_version AS version
WHERE version.visibility_state IN ('ready', 'active', 'superseded')
  AND NOT EXISTS (
    SELECT 1
    FROM toolycity.schedule_import_attempt AS attempt
    WHERE attempt.attempt_id = version.materializing_attempt_id
      AND attempt.admission_purpose = 'controlled_validation'
  );

CREATE VIEW toolycity.schedule_version_source_terms_readable
  WITH (security_barrier = true) AS
SELECT terms.*
FROM toolycity.schedule_version_source_terms AS terms
JOIN toolycity.schedule_version_readable AS version
  USING (provider_id, dataset_id, version_id);

REVOKE ALL ON TABLE toolycity.schedule_version_source_terms FROM PUBLIC;
REVOKE SELECT ON TABLE toolycity.schedule_version_source_terms FROM toolycity_app;
GRANT SELECT, INSERT ON TABLE toolycity.schedule_version_source_terms TO toolycity_app;
GRANT SELECT ON TABLE toolycity.schedule_version_source_terms_readable TO toolycity_app;
GRANT SELECT (
  provider_id,
  dataset_id,
  version_id,
  source_uri,
  source_archive_sha256,
  attributions_csv,
  licenses_csv
) ON TABLE toolycity.schedule_version TO toolycity_app;
