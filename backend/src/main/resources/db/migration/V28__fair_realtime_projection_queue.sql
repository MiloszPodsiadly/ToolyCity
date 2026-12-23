CREATE INDEX realtime_projection_intent_pending_total
  ON toolycity.realtime_projection_intent
    (
      requested_at,
      provider_id COLLATE "C",
      namespace_kind COLLATE "C",
      namespace_value COLLATE "C",
      vehicle_id COLLATE "C"
    );

DROP INDEX toolycity.realtime_typed_projection_intent_pending;

CREATE INDEX realtime_typed_projection_intent_pending_total
  ON toolycity.realtime_typed_projection_intent
    (
      requested_at,
      provider_id COLLATE "C",
      dataset_id COLLATE "C",
      feed_id COLLATE "C",
      capability COLLATE "C",
      feed_scope_id,
      entity_key COLLATE "C"
    );
