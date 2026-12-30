ALTER TABLE toolycity.storage_reservation
  DROP CONSTRAINT storage_reservation_operation_kind_check,
  ADD CONSTRAINT storage_reservation_operation_kind_check
    CHECK (operation_kind IN (
      'schedule_import', 'realtime_history', 'realtime_retention'
    ));
