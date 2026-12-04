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
    }) {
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
          VALUES ($1, $2, $3, $4, $5, 'PROCESSING', $6)
          RETURNING *
        `,
        [id, originalFilename, contentType, gcsBucket, gcsObjectName, uploadedByUserId]
      );

      return result.rows[0];
    },

    /**
     * Persist a batch of row-level validation errors inside a single transaction.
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
          `,
          [importIds, rowNumbers, rawOrderIds, rawCustomerIds, errorCodes, errorMessages]
        );
        await client.query('COMMIT');
        return { insertedCount: result.rowCount || errors.length };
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
            file_size_bytes = $3,
            gcs_object_name = COALESCE($4, gcs_object_name),
            total_rows = $5,
            valid_rows = $6,
            invalid_rows = $7,
            inserted_rows = $8,
            duplicate_rows = $9,
            updated_at = NOW(),
            completed_at = NOW()
          WHERE id = $1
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

      return result.rows[0];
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
        ]
      );

      return result.rows[0];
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
