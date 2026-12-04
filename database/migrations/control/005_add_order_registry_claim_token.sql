-- Control database migration 005: add operation-scoped claim_token to order_registry
-- so PENDING claims can only be confirmed, reconciled, or released by the owning operation.

ALTER TABLE order_registry
  ADD COLUMN IF NOT EXISTS claim_token UUID;

CREATE INDEX IF NOT EXISTS idx_order_registry_import_claim
  ON order_registry (import_id, claim_token)
  WHERE state = 'PENDING';
