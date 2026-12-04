const { z } = require('zod');
const { AppError } = require('../middlewares/errorHandler');

const uuidParamSchema = z.string().uuid('Import ID must be a valid UUID');

/**
 * HTTP controller for `GET /imports/:id`.
 * Returns safe import metadata and counters without exposing secrets or raw error payloads.
 * @param {{ importRepository: ReturnType<import('../modules/imports/importRepository').createImportRepository> }} deps
 */
function createImportReadController({ importRepository }) {
  if (!importRepository) {
    throw new Error('importRepository is required');
  }

  return {
    async getImportById(req, res) {
      const parsedId = uuidParamSchema.safeParse(req.params.id);
      if (!parsedId.success) {
        throw new AppError('Invalid import ID format; expected UUID', {
          statusCode: 400,
          code: 'INVALID_IMPORT_ID',
        });
      }

      const row = await importRepository.findImportById(parsedId.data);
      if (!row) {
        throw new AppError(`Import "${parsedId.data}" not found`, {
          statusCode: 404,
          code: 'IMPORT_NOT_FOUND',
        });
      }

      res.status(200).json({
        importId: row.id,
        status: row.status,
        originalFilename: row.original_filename,
        contentType: row.content_type,
        fileSizeBytes: row.file_size_bytes !== null ? Number(row.file_size_bytes) : null,
        gcsBucket: row.gcs_bucket,
        gcsObjectPath: row.gcs_object_name,
        totalRows: row.total_rows,
        validRows: row.valid_rows,
        invalidRows: row.invalid_rows,
        insertedRows: row.inserted_rows,
        duplicateRows: row.duplicate_rows,
        retryCount: row.retry_count,
        errorSummary: row.error_summary,
        queuedAt: row.queued_at,
        lastAttemptAt: row.last_attempt_at,
        createdAt: row.created_at,
        updatedAt: row.updated_at,
        completedAt: row.completed_at,
      });
    },
  };
}

module.exports = {
  createImportReadController,
};
