ALTER TABLE toolycity.storage_reservation
  ADD COLUMN watermarked_bytes bigint NOT NULL DEFAULT 0,
  ADD CONSTRAINT storage_reservation_watermarked_bytes_ck
    CHECK (watermarked_bytes >= 0 AND watermarked_bytes <= consumed_bytes);
