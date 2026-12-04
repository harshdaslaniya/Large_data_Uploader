const path = require('path');
const { Transform } = require('stream');
const { pipeline } = require('stream/promises');
const { Storage } = require('@google-cloud/storage');
const { AppError } = require('../../middlewares/errorHandler');

/**
 * Strip path segments and unsafe characters from an uploaded filename.
 * @param {string} filename
 */
function sanitizeFilename(filename) {
  const base = path.posix.basename(String(filename || '').replace(/\\/g, '/'));
  const cleaned = base
    .replace(/[^a-zA-Z0-9._-]/g, '_')
    .replace(/^_+/, '')
    .replace(/^\.+/, '');
  return cleaned || 'upload.csv';
}

/**
 * Build a collision-resistant GCS object path: `imports/{importId}/{timestamp}-{filename}`.
 * @param {{ importId: string, filename: string, timestamp?: string | number | Date }} params
 */
function buildObjectName({ importId, filename, timestamp }) {
  if (!importId || typeof importId !== 'string' || importId.trim() === '') {
    throw new Error('importId is required to build a GCS object path');
  }

  const cleanImportId = importId.trim().replace(/[^a-zA-Z0-9_-]/g, '_');
  const safeFilename = sanitizeFilename(filename);

  let formattedTimestamp;
  if (timestamp instanceof Date) {
    formattedTimestamp = timestamp.toISOString().replace(/[:.]/g, '-');
  } else if (typeof timestamp === 'number' || typeof timestamp === 'string') {
    formattedTimestamp = String(timestamp).replace(/[^a-zA-Z0-9_-]/g, '-');
  } else {
    formattedTimestamp = new Date().toISOString().replace(/[:.]/g, '-');
  }

  return `imports/${cleanImportId}/${formattedTimestamp}-${safeFilename}`;
}

/**
 * Normalize custom metadata values to strings as required by GCS object metadata.
 * @param {Record<string, unknown>} metadata
 */
function normalizeCustomMetadata(metadata = {}) {
  const normalized = {};
  for (const [key, value] of Object.entries(metadata)) {
    if (value !== undefined && value !== null) {
      normalized[key] = String(value);
    }
  }
  return normalized;
}

/**
 * Create a streaming GCS adapter authenticated exclusively via Application Default Credentials (ADC).
 * Designed to work with minimal bucket IAM such as `roles/storage.objectCreator` (write-only).
 * @param {{
 *   projectId: string,
 *   bucketName: string,
 *   logger?: import('pino').Logger,
 *   StorageClass?: typeof Storage
 * }} options
 */
function createGcsStorageAdapter({ projectId, bucketName, logger, StorageClass = Storage }) {
  if (!projectId || !bucketName) {
    throw new Error('projectId and bucketName are required to initialize GCS adapter');
  }

  // Initialize with ADC discovery only (no keyFilename or embedded credentials).
  const storage = new StorageClass({ projectId });
  const bucket = storage.bucket(bucketName);

  return {
    /**
     * Stream a Readable directly into GCS without buffering the file in memory.
     * @param {{
     *   importId: string,
     *   filename: string,
     *   stream: import('stream').Readable,
     *   contentType?: string,
     *   metadata?: Record<string, unknown>,
     *   timestamp?: string | number | Date,
     *   resumable?: boolean
     * }} params
     */
    async uploadStream({
      importId,
      filename,
      stream,
      contentType = 'text/csv',
      metadata = {},
      timestamp,
      resumable = false,
    }) {
      if (!stream || typeof stream.pipe !== 'function') {
        throw new Error('A readable stream is required for uploadStream');
      }

      const safeFilename = sanitizeFilename(filename);
      const objectName = buildObjectName({ importId, filename, timestamp });
      const file = bucket.file(objectName);

      const normalizedMetadata = normalizeCustomMetadata({
        import_id: importId,
        original_filename: filename || safeFilename,
        ...metadata,
      });

      let bytesUploaded = 0;
      const byteCounter = new Transform({
        transform(chunk, _encoding, callback) {
          bytesUploaded += chunk.length;
          callback(null, chunk);
        },
      });

      const writeStream = file.createWriteStream({
        resumable,
        contentType,
        metadata: {
          metadata: normalizedMetadata,
        },
      });

      if (logger) {
        logger.info(
          { importId, bucket: bucketName, objectName, contentType },
          'Starting GCS streaming upload'
        );
      }

      try {
        await pipeline(stream, byteCounter, writeStream);

        const uploadedAt = new Date().toISOString();

        if (logger) {
          logger.info(
            {
              importId,
              bucket: bucketName,
              objectName,
              bytesUploaded,
              contentType,
            },
            'Completed GCS streaming upload'
          );
        }

        return {
          bucket: bucketName,
          objectName,
          gcsUri: `gs://${bucketName}/${objectName}`,
          originalFilename: filename || safeFilename,
          sanitizedFilename: safeFilename,
          contentType,
          bytesUploaded,
          uploadedAt,
          generation: file.metadata?.generation || null,
          metadata: normalizedMetadata,
        };
      } catch (err) {
        if (!stream.destroyed) {
          stream.destroy();
        }
        if (!byteCounter.destroyed) {
          byteCounter.destroy();
        }
        if (!writeStream.destroyed) {
          writeStream.destroy();
        }

        if (logger) {
          logger.error(
            {
              importId,
              bucket: bucketName,
              objectName,
              bytesUploaded,
              errMessage: err.message,
              errCode: err.code,
            },
            'GCS streaming upload failed'
          );
        }

        throw new AppError(`GCS upload failed: ${err.message}`, {
          statusCode: 502,
          code: 'GCS_UPLOAD_FAILED',
        });
      }
    },
  };
}

module.exports = {
  sanitizeFilename,
  buildObjectName,
  createGcsStorageAdapter,
};
