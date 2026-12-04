-- Control database migration 003: support COMPLETED_WITH_ERRORS status, duplicate_rows counter,
-- and optional uploaded_by_user_id attribution on imports.

ALTER TABLE imports
  DROP CONSTRAINT IF EXISTS imports_status_check;

ALTER TABLE imports
  ADD CONSTRAINT imports_status_check CHECK (
    status IN (
      'UPLOADING',
      'UPLOAD_FAILED',
      'QUEUED',
      'PROCESSING',
      'COMPLETED',
      'COMPLETED_WITH_ERRORS',
      'PARTIALLY_COMPLETED',
      'FAILED'
    )
  );

ALTER TABLE imports
  ADD COLUMN IF NOT EXISTS duplicate_rows INTEGER NOT NULL DEFAULT 0 CHECK (duplicate_rows >= 0);

ALTER TABLE imports
  ADD COLUMN IF NOT EXISTS uploaded_by_user_id UUID REFERENCES users (id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_imports_uploaded_by_user
  ON imports (uploaded_by_user_id, created_at DESC);
