/**
 * Control-plane persistence repository for `imports` and `import_errors`.
 * @param {import('pg').Pool} controlPool
 */
function createImportRepository(controlPool) {
  if (!controlPool) {
    throw new Error('controlPool is required');
  }

  return {
    async createImport({
      id,
      originalFilename,
      contentType = null,
      gcsBucket,
      gcsObjectName,
      uploadedByUserId = null,
      status = 'PROCESSING',
    }) {
      if (status !== 'UPLOADING' && status !== 'PROCESSING') {
        throw new Error(`Invalid initial import status: ${status}`);
      }

      const result = await controlPool.query(
        `
          INSERT INTO imports (
            id,
            original_filename,
            content_type,
            gcs_bucket,
            gcs_object_name,
            status,
            uploaded_by_user_id
          )
          VALUES ($1, $2, $3, $4, $5, $6, $7)
          RETURNING *
        `,
        [id, originalFilename, contentType, gcsBucket, gcsObjectName, status, uploadedByUserId]
      );

      return result.rows[0];
    },

    /**
     * Atomically transition an import from UPLOADING -> QUEUED after GCS upload succeeds.
     */
    async markQueued({ id, fileSizeBytes = null, gcsObjectName = null }) {
      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = 'QUEUED',
            file_size_bytes = COALESCE($2, file_size_bytes),
            gcs_object_name = COALESCE($3, gcs_object_name),
            queued_at = COALESCE(queued_at, NOW()),
            updated_at = NOW()
          WHERE id = $1
            AND status IN ('UPLOADING', 'QUEUED')
          RETURNING *
        `,
        [id, fileSizeBytes, gcsObjectName]
      );

      return result.rows[0] || null;
    },

    /**
     * Atomically transition an import to UPLOAD_FAILED if streaming upload to GCS fails.
     */
    async markUploadFailed({ id, errorSummary }) {
      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = 'UPLOAD_FAILED',
            error_summary = $2,
            updated_at = NOW(),
            completed_at = NOW()
          WHERE id = $1
            AND status IN ('UPLOADING', 'PROCESSING')
          RETURNING *
        `,
        [id, String(errorSummary || 'Upload failed').slice(0, 1000)]
      );

      return result.rows[0] || null;
    },

    /**
     * Atomically claim a queued/retrying import for worker processing.
     * Never transitions terminal COMPLETED, COMPLETED_WITH_ERRORS, or UPLOAD_FAILED records.
     */
    async claimForProcessing({ id, retryCount = 0 }) {
      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = 'PROCESSING',
            retry_count = GREATEST(retry_count, $2),
            last_attempt_at = NOW(),
            completed_at = NULL,
            updated_at = NOW()
          WHERE id = $1
            AND status IN ('QUEUED', 'PROCESSING', 'FAILED')
          RETURNING *
        `,
        [id, Math.max(0, retryCount)]
      );

      return result.rows[0] || null;
    },

    /**
     * Record a transient failure when BullMQ will retry the job:
     * keeps status = 'QUEUED' (never prematurely 'FAILED') and increments retry_count.
     */
    async recordRetryableFailure({
      id,
      retryCount,
      fileSizeBytes = null,
      gcsObjectName = null,
      totalRows = 0,
      validRows = 0,
      invalidRows = 0,
      insertedRows = 0,
      duplicateRows = 0,
      errorSummary,
    }) {
      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = 'QUEUED',
            retry_count = GREATEST(retry_count, $2),
            file_size_bytes = COALESCE($3, file_size_bytes),
            gcs_object_name = COALESCE($4, gcs_object_name),
            total_rows = $5,
            valid_rows = $6,
            invalid_rows = $7,
            inserted_rows = $8,
            duplicate_rows = $9,
            error_summary = $10,
            completed_at = NULL,
            updated_at = NOW()
          WHERE id = $1
            AND status IN ('PROCESSING', 'QUEUED')
          RETURNING *
        `,
        [
          id,
          Math.max(0, retryCount),
          fileSizeBytes,
          gcsObjectName,
          totalRows,
          validRows,
          invalidRows,
          insertedRows,
          duplicateRows,
          String(errorSummary || 'Transient processing error; retry scheduled').slice(0, 1000),
        ]
      );

      return result.rows[0] || null;
    },

    /**
     * Persist a batch of row-level validation errors idempotently inside a single transaction.
     * Uses migration 006's unique index on (import_id, row_number) so job retries never duplicate rows.
     * @param {string} importId
     * @param {ReadonlyArray<{ rowNumber: number, rawOrderId: string | null, rawCustomerId: string | null, errorCode: string, errorMessage: string }>} errors
     */
    async insertImportErrors(importId, errors) {
      if (!Array.isArray(errors) || errors.length === 0) {
        return { insertedCount: 0 };
      }

      const importIds = [];
      const rowNumbers = [];
      const rawOrderIds = [];
      const rawCustomerIds = [];
      const errorCodes = [];
      const errorMessages = [];

      for (const item of errors) {
        importIds.push(importId);
        rowNumbers.push(item.rowNumber);
        rawOrderIds.push(item.rawOrderId ? String(item.rawOrderId).slice(0, 128) : null);
        rawCustomerIds.push(item.rawCustomerId ? String(item.rawCustomerId).slice(0, 128) : null);
        errorCodes.push(item.errorCode);
        errorMessages.push(String(item.errorMessage).slice(0, 512));
      }

      const client = await controlPool.connect();
      try {
        await client.query('BEGIN');
        const result = await client.query(
          `
            INSERT INTO import_errors (
              import_id,
              row_number,
              raw_order_id,
              raw_customer_id,
              error_code,
              error_message
            )
            SELECT *
            FROM UNNEST(
              $1::uuid[],
              $2::integer[],
              $3::text[],
              $4::text[],
              $5::text[],
              $6::text[]
            )
            ON CONFLICT (import_id, row_number) DO NOTHING
          `,
          [importIds, rowNumbers, rawOrderIds, rawCustomerIds, errorCodes, errorMessages]
        );
        await client.query('COMMIT');
        return { insertedCount: result.rowCount || 0 };
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      } finally {
        client.release();
      }
    },

    async markCompleted({
      id,
      status,
      fileSizeBytes = null,
      gcsObjectName,
      totalRows,
      validRows,
      invalidRows,
      insertedRows,
      duplicateRows,
    }) {
      if (status !== 'COMPLETED' && status !== 'COMPLETED_WITH_ERRORS') {
        throw new Error(`Invalid terminal completion status: ${status}`);
      }

      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = $2,
            file_size_bytes = COALESCE($3, file_size_bytes),
            gcs_object_name = COALESCE($4, gcs_object_name),
            total_rows = $5,
            valid_rows = $6,
            invalid_rows = $7,
            inserted_rows = $8,
            duplicate_rows = $9,
            error_summary = NULL,
            updated_at = NOW(),
            completed_at = NOW()
          WHERE id = $1
            AND status IN ('PROCESSING', 'QUEUED')
          RETURNING *
        `,
        [
          id,
          status,
          fileSizeBytes,
          gcsObjectName || null,
          totalRows,
          validRows,
          invalidRows,
          insertedRows,
          duplicateRows,
        ]
      );

      return result.rows[0] || null;
    },

    async markFailed({
      id,
      fileSizeBytes = null,
      gcsObjectName = null,
      totalRows = 0,
      validRows = 0,
      invalidRows = 0,
      insertedRows = 0,
      duplicateRows = 0,
      retryCount = null,
      errorSummary,
    }) {
      const result = await controlPool.query(
        `
          UPDATE imports
          SET
            status = 'FAILED',
            file_size_bytes = COALESCE($2, file_size_bytes),
            gcs_object_name = COALESCE($3, gcs_object_name),
            total_rows = $4,
            valid_rows = $5,
            invalid_rows = $6,
            inserted_rows = $7,
            duplicate_rows = $8,
            retry_count = COALESCE($10, retry_count),
            error_summary = $9,
            updated_at = NOW(),
            completed_at = NOW()
          WHERE id = $1
          RETURNING *
        `,
        [
          id,
          fileSizeBytes,
          gcsObjectName,
          totalRows,
          validRows,
          invalidRows,
          insertedRows,
          duplicateRows,
          String(errorSummary || 'Import failed').slice(0, 1000),
          retryCount,
        ]
      );

      return result.rows[0] || null;
    },

    async findImportById(id) {
      const result = await controlPool.query('SELECT * FROM imports WHERE id = $1 LIMIT 1', [id]);
      return result.rows[0] || null;
    },
  };
}

module.exports = {
  createImportRepository,
};
