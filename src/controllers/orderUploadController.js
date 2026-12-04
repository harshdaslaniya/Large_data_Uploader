const path = require('path');
const Busboy = require('busboy');
const { AppError } = require('../middlewares/errorHandler');

const ALLOWED_CSV_MIME_TYPES = new Set([
  'text/csv',
  'application/csv',
  'text/plain',
  'application/vnd.ms-excel',
  'application/octet-stream',
]);

function isCsvUploadValid(filename, mimeType) {
  if (!filename || typeof filename !== 'string') {
    return { ok: false, reason: 'Uploaded file must include a filename' };
  }

  const ext = path.extname(filename.trim()).toLowerCase();
  if (ext !== '.csv') {
    return { ok: false, reason: 'Only .csv files are supported' };
  }

  const normalizedMime = String(mimeType || '')
    .split(';')[0]
    .trim()
    .toLowerCase();

  if (normalizedMime && !ALLOWED_CSV_MIME_TYPES.has(normalizedMime)) {
    return {
      ok: false,
      reason: `Unsupported MIME type "${normalizedMime}"; expected CSV`,
    };
  }

  return { ok: true };
}

/**
 * HTTP controller for streaming `POST /upload-orders` multipart uploads via Busboy.
 * Never buffers the full uploaded file in memory or disk.
 *
 * @param {{
 *   orderImportService: ReturnType<import('../modules/imports/orderImportService').createOrderImportService>,
 *   maxUploadBytes?: number,
 *   uploadFieldName?: string
 * }} deps
 */
function createOrderUploadController({
  orderImportService,
  maxUploadBytes = 50 * 1024 * 1024,
  uploadFieldName = 'file',
}) {
  if (!orderImportService) {
    throw new Error('orderImportService is required');
  }

  return function uploadOrders(req, res, next) {
    if (!req.is('multipart/form-data')) {
      return next(
        new AppError('Request Content-Type must be multipart/form-data', {
          statusCode: 400,
          code: 'INVALID_CONTENT_TYPE',
        })
      );
    }

    let settled = false;
    let fileReceived = false;
    let activeFileStream = null;
    let activeIngestPromise = null;
    let busboyInstance = null;

    function failOnce(err) {
      if (settled) {
        return;
      }
      settled = true;
      req.off('aborted', onClientDisconnect);
      req.off('close', onClientDisconnect);

      if (activeFileStream && !activeFileStream.destroyed) {
        activeFileStream.destroy(err);
      }
      if (busboyInstance) {
        req.unpipe(busboyInstance);
        if (!busboyInstance.destroyed) {
          busboyInstance.destroy(err);
        }
      }
      if (!req.complete && !req.destroyed) {
        req.resume();
      }
      next(err);
    }

    function onClientDisconnect() {
      if (!settled && !req.complete) {
        failOnce(
          new AppError('Client disconnected during upload', {
            statusCode: 499,
            code: 'CLIENT_DISCONNECTED',
          })
        );
      }
    }

    req.on('aborted', onClientDisconnect);
    req.on('close', onClientDisconnect);

    try {
      busboyInstance = Busboy({
        headers: req.headers,
        limits: {
          files: 1,
          fileSize: maxUploadBytes,
        },
      });
    } catch (err) {
      req.off('aborted', onClientDisconnect);
      req.off('close', onClientDisconnect);
      return next(
        new AppError(`Invalid multipart headers: ${err.message}`, {
          statusCode: 400,
          code: 'INVALID_MULTIPART',
        })
      );
    }

    busboyInstance.on('file', (fieldname, fileStream, info) => {
      // Prevent unhandled 'error' events if busboy or teardown destroys fileStream.
      // When activeIngestPromise is active, let its catch handler finish DB cleanup
      // and invoke failOnce with the root error instead of racing with teardown ABORT_ERR.
      fileStream.on('error', (err) => {
        if (!activeIngestPromise) {
          failOnce(err);
        }
      });

      if (settled) {
        fileStream.resume();
        return;
      }

      if (fieldname !== uploadFieldName) {
        fileStream.resume();
        return failOnce(
          new AppError(`Unexpected file field "${fieldname}"; expected "${uploadFieldName}"`, {
            statusCode: 400,
            code: 'INVALID_UPLOAD_FIELD',
          })
        );
      }

      if (fileReceived) {
        fileStream.resume();
        return failOnce(
          new AppError('Only one CSV file may be uploaded per request', {
            statusCode: 400,
            code: 'TOO_MANY_FILES',
          })
        );
      }

      const fileCheck = isCsvUploadValid(info?.filename, info?.mimeType);
      if (!fileCheck.ok) {
        fileStream.resume();
        return failOnce(
          new AppError(fileCheck.reason, {
            statusCode: 415,
            code: 'UNSUPPORTED_FILE_TYPE',
          })
        );
      }

      fileReceived = true;
      activeFileStream = fileStream;

      fileStream.on('limit', () => {
        const sizeErr = new AppError(
          `Uploaded file exceeds maximum allowed size of ${maxUploadBytes} bytes`,
          {
            statusCode: 413,
            code: 'FILE_TOO_LARGE',
          }
        );
        // Defer teardown until after busboy sets `fileStream.truncated = true` synchronously.
        process.nextTick(() => {
          failOnce(sizeErr);
        });
      });

      activeIngestPromise = orderImportService.enqueueOrderCsvUpload({
        filename: info.filename,
        contentType: info.mimeType || 'text/csv',
        stream: fileStream,
        uploadedByUserId: req.user?.id || null,
        requestId: req.id,
        logger: req.log,
      });

      // Prevent unhandled rejection if ingestion fails before busboy emits 'finish'
      activeIngestPromise.catch((err) => {
        failOnce(err);
      });
    });

    busboyInstance.on('filesLimit', () => {
      failOnce(
        new AppError('Only one CSV file may be uploaded per request', {
          statusCode: 400,
          code: 'TOO_MANY_FILES',
        })
      );
    });

    busboyInstance.on('error', (err) => {
      failOnce(
        new AppError(`Malformed multipart upload: ${err.message}`, {
          statusCode: 400,
          code: 'INVALID_MULTIPART',
        })
      );
    });

    busboyInstance.on('finish', async () => {
      req.off('aborted', onClientDisconnect);
      req.off('close', onClientDisconnect);

      if (settled) {
        return;
      }

      if (!fileReceived || !activeIngestPromise) {
        return failOnce(
          new AppError(`CSV file field "${uploadFieldName}" is required`, {
            statusCode: 400,
            code: 'MISSING_FILE',
          })
        );
      }

      try {
        const result = await activeIngestPromise;
        if (settled) {
          return;
        }
        settled = true;
        res.status(202).json(result);
      } catch (err) {
        failOnce(err);
      }
    });

    req.pipe(busboyInstance);
  };
}

module.exports = {
  ALLOWED_CSV_MIME_TYPES,
  isCsvUploadValid,
  createOrderUploadController,
};
