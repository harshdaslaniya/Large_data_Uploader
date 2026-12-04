-- Control database schema: import tracking, row-level errors, and virtual-shard registry.

CREATE TABLE IF NOT EXISTS imports (
  id UUID PRIMARY KEY,
  original_filename TEXT NOT NULL,
  content_type TEXT,
  file_size_bytes BIGINT CHECK (file_size_bytes IS NULL OR file_size_bytes >= 0),
  gcs_bucket TEXT NOT NULL,
  gcs_object_name TEXT NOT NULL,
  status TEXT NOT NULL CHECK (
    status IN (
      'UPLOADING',
      'UPLOAD_FAILED',
      'QUEUED',
      'PROCESSING',
      'COMPLETED',
      'PARTIALLY_COMPLETED',
      'FAILED'
    )
  ),
  total_rows INTEGER NOT NULL DEFAULT 0 CHECK (total_rows >= 0),
  valid_rows INTEGER NOT NULL DEFAULT 0 CHECK (valid_rows >= 0),
  invalid_rows INTEGER NOT NULL DEFAULT 0 CHECK (invalid_rows >= 0),
  inserted_rows INTEGER NOT NULL DEFAULT 0 CHECK (inserted_rows >= 0),
  retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
  error_summary TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_imports_status_created_at
  ON imports (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_imports_created_at
  ON imports (created_at DESC);

CREATE TABLE IF NOT EXISTS import_errors (
  id BIGSERIAL PRIMARY KEY,
  import_id UUID NOT NULL REFERENCES imports (id) ON DELETE CASCADE,
  row_number INTEGER NOT NULL CHECK (row_number > 0),
  raw_order_id TEXT,
  raw_customer_id TEXT,
  error_code TEXT NOT NULL,
  error_message TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_import_errors_import_row
  ON import_errors (import_id, row_number);

CREATE TABLE IF NOT EXISTS shard_registry (
  virtual_shard_id INTEGER PRIMARY KEY CHECK (virtual_shard_id >= 0),
  physical_shard_id TEXT NOT NULL CHECK (length(trim(physical_shard_id)) > 0),
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (
    status IN ('ACTIVE', 'MIGRATING', 'READ_ONLY', 'INACTIVE')
  ),
  mapping_version BIGINT NOT NULL DEFAULT 1 CHECK (mapping_version >= 1),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_shard_registry_physical_status
  ON shard_registry (physical_shard_id, status);
