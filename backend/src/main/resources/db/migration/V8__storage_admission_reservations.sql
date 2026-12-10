CREATE TABLE toolycity.storage_budget_state (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  project_name text COLLATE "C",
  storage_identity text COLLATE "C",
  sampled_at timestamptz,
  observed_bytes bigint CHECK (observed_bytes IS NULL OR observed_bytes >= 0),
  postgres_bytes bigint CHECK (postgres_bytes IS NULL OR postgres_bytes >= 0),
  available_bytes bigint CHECK (available_bytes IS NULL OR available_bytes >= 0),
  consumed_since_sample_bytes bigint NOT NULL DEFAULT 0
    CHECK (consumed_since_sample_bytes >= 0),
  last_consumed_at timestamptz,
  total_budget_bytes bigint NOT NULL DEFAULT 50000000000
    CHECK (total_budget_bytes > 0),
  postgres_budget_bytes bigint NOT NULL DEFAULT 16000000000
    CHECK (postgres_budget_bytes > 0),
  kafka_budget_bytes bigint NOT NULL DEFAULT 8000000000
    CHECK (kafka_budget_bytes > 0),
  redis_budget_bytes bigint NOT NULL DEFAULT 2000000000
    CHECK (redis_budget_bytes > 0),
  logs_budget_bytes bigint NOT NULL DEFAULT 4000000000
    CHECK (logs_budget_bytes > 0),
  free_space_reserve_bytes bigint NOT NULL DEFAULT 20000000000
    CHECK (free_space_reserve_bytes >= 0),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (
    (project_name IS NULL AND storage_identity IS NULL AND sampled_at IS NULL
      AND observed_bytes IS NULL AND postgres_bytes IS NULL AND available_bytes IS NULL)
    OR
    (project_name IS NOT NULL AND storage_identity IS NOT NULL AND sampled_at IS NOT NULL
      AND observed_bytes IS NOT NULL AND postgres_bytes IS NOT NULL AND available_bytes IS NOT NULL)
  )
);

INSERT INTO toolycity.storage_budget_state (singleton) VALUES (true);

CREATE TABLE toolycity.storage_reservation (
  reservation_id uuid PRIMARY KEY,
  operation_kind text NOT NULL
    CHECK (operation_kind IN ('schedule_import', 'realtime_history')),
  owner_id text COLLATE "C" NOT NULL,
  project_name text COLLATE "C" NOT NULL,
  storage_identity text COLLATE "C" NOT NULL,
  sampled_at timestamptz NOT NULL,
  reserved_rows bigint NOT NULL CHECK (reserved_rows > 0),
  reserved_bytes bigint NOT NULL CHECK (reserved_bytes > 0),
  consumed_rows bigint NOT NULL DEFAULT 0 CHECK (consumed_rows >= 0),
  consumed_bytes bigint NOT NULL DEFAULT 0 CHECK (consumed_bytes >= 0),
  fence_epoch bigint NOT NULL DEFAULT 1 CHECK (fence_epoch > 0),
  state text NOT NULL CHECK (state IN ('active', 'committed', 'released', 'expired')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  heartbeat_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  expires_at timestamptz NOT NULL,
  CHECK (consumed_rows <= reserved_rows),
  CHECK (consumed_bytes <= reserved_bytes),
  CHECK (state <> 'active' OR expires_at > heartbeat_at)
);

CREATE UNIQUE INDEX storage_reservation_active_owner_uq
  ON toolycity.storage_reservation (operation_kind, owner_id)
  WHERE state = 'active';
CREATE INDEX storage_reservation_terminal_age_idx
  ON toolycity.storage_reservation (heartbeat_at, reservation_id)
  WHERE state <> 'active';

REVOKE ALL ON TABLE
  toolycity.storage_budget_state,
  toolycity.storage_reservation
FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE
  toolycity.storage_budget_state,
  toolycity.storage_reservation
TO toolycity_app;
