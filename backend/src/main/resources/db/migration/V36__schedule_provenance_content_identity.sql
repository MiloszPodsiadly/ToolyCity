ALTER TABLE toolycity.schedule_import_attempt
  ALTER COLUMN content_identity_version SET DEFAULT 3,
  DROP CONSTRAINT schedule_import_attempt_content_identity_version_check,
  ADD CONSTRAINT schedule_import_attempt_content_identity_version_check
    CHECK (content_identity_version BETWEEN 1 AND 3);
