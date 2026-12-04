-- Control database migration 004: global order_id uniqueness & shard-lookup registry.
-- Preserves customer_id-based shard routing while preventing duplicate order_ids across
-- different physical shards when customer_ids differ.

CREATE TABLE IF NOT EXISTS order_registry (
  order_id TEXT PRIMARY KEY CHECK (length(trim(order_id)) > 0),
  customer_id TEXT NOT NULL CHECK (length(trim(customer_id)) > 0),
  virtual_shard_id INTEGER NOT NULL CHECK (virtual_shard_id >= 0),
  physical_shard_id TEXT NOT NULL CHECK (length(trim(physical_shard_id)) > 0),
  import_id UUID NOT NULL REFERENCES imports (id) ON DELETE CASCADE,
  state TEXT NOT NULL CHECK (state IN ('PENDING', 'COMMITTED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_order_registry_customer_id
  ON order_registry (customer_id);

CREATE INDEX IF NOT EXISTS idx_order_registry_import_id
  ON order_registry (import_id);

CREATE INDEX IF NOT EXISTS idx_order_registry_pending_state
  ON order_registry (state)
  WHERE state = 'PENDING';
