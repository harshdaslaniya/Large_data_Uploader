-- Control database migration 006:
-- 1. Enforce uniqueness on import_errors(import_id, row_number) for retry-safe error recording,
--    failing loudly if pre-existing duplicates are found (never silently deleting data).
-- 2. Add nullable worker-lifecycle timestamps (queued_at, last_attempt_at) on imports while
--    reusing the existing retry_count column.

DO $$
DECLARE
  duplicate_groups INTEGER;
BEGIN
  SELECT COUNT(*)
  INTO duplicate_groups
  FROM (
    SELECT import_id, row_number
    FROM import_errors
    GROUP BY import_id, row_number
    HAVING COUNT(*) > 1
  ) AS duplicates;

  IF duplicate_groups > 0 THEN
    RAISE EXCEPTION
      'Cannot create unique index on import_errors(import_id, row_number): % duplicate (import_id, row_number) group(s) already exist',
      duplicate_groups;
  END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_import_errors_import_row
  ON import_errors (import_id, row_number);

-- Replace the non-unique index created in 001_init_control_schema.sql with the unique index above.
DROP INDEX IF EXISTS idx_import_errors_import_row;

ALTER TABLE imports
  ADD COLUMN IF NOT EXISTS queued_at TIMESTAMPTZ;

ALTER TABLE imports
  ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ;
