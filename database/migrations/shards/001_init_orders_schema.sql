-- Order shard database schema: deployed identically to every configured physical order shard.
-- Note: import_id logically references control.imports(id); PostgreSQL cannot enforce cross-database FKs.

CREATE TABLE IF NOT EXISTS orders (
  order_id TEXT PRIMARY KEY CHECK (length(trim(order_id)) > 0),
  customer_id TEXT NOT NULL CHECK (length(trim(customer_id)) > 0),
  order_date TIMESTAMPTZ NOT NULL,
  order_amount NUMERIC(12, 2) NOT NULL CHECK (order_amount >= 0),
  status TEXT NOT NULL CHECK (length(trim(status)) > 0),
  virtual_shard_id INTEGER NOT NULL CHECK (virtual_shard_id >= 0),
  import_id UUID NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_date
  ON orders (customer_id, order_date DESC);

CREATE INDEX IF NOT EXISTS idx_orders_virtual_shard
  ON orders (virtual_shard_id);

CREATE INDEX IF NOT EXISTS idx_orders_import_id
  ON orders (import_id);

CREATE INDEX IF NOT EXISTS idx_orders_status
  ON orders (status);
