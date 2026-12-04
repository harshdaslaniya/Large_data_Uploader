const crypto = require('crypto');
const { buildObjectName } = require('../../infrastructure/gcs/gcsAdapter');
const { processOrderCsvStream } = require('./csvOrderProcessor');
const { fanOutReadableStream } = require('../../utils/streamFanout');
const { AppError } = require('../../middlewares/errorHandler');

/**
 * Orchestrate streaming CSV ingestion:
 *   HTTP upload stream ─▶ coordinated fan-out
 *     ├─▶ GCS streaming upload (ADC, write-only IAM)
 *     └─▶ Streaming CSV parser/validator ─▶ bounded shard-grouped DB batches + import_errors batches
 *
 * @param {{
 *   gcsStorageAdapter: { uploadStream: Function },
 *   gcsBucketName: string,
 *   importRepository: ReturnType<import('./importRepository').createImportRepository>,
 *   orderRepository: ReturnType<import('../orders/orderRepository').createOrderRepository>,
 *   batchSize?: number,
 *   errorBatchSize?: number,
 *   maxSampleErrors?: number,
 *   allowedStatuses?: ReadonlyArray<string>,
 *   logger?: import('pino').Logger
 * }} deps
 */
function createOrderImportService({
  gcsStorageAdapter,
  gcsBucketName,
  importRepository,
  orderRepository,
  batchSize = 500,
  errorBatchSize = 500,
  maxSampleErrors = 50,
  allowedStatuses,
  logger,
}) {
  if (!gcsStorageAdapter || !gcsBucketName || !importRepository || !orderRepository) {
    throw new Error(
      'gcsStorageAdapter, gcsBucketName, importRepository, and orderRepository are required'
    );
  }

  return {
    async ingestOrderCsvStream({
      filename,
      contentType = 'text/csv',
      stream,
      uploadedByUserId = null,
      requestId,
      logger: reqLogger,
    }) {
      const log = reqLogger || logger;
      const importId = crypto.randomUUID();
      const uploadTimestamp = new Date();
      const plannedObjectName = buildObjectName({
        importId,
        filename,
        timestamp: uploadTimestamp,
      });

      if (log) {
        log.info(
          {
            importId,
            requestId,
            filename,
            gcsBucket: gcsBucketName,
            gcsObjectPath: plannedObjectName,
            uploadedByUserId,
          },
          'Starting order CSV import'
        );
      }

      await importRepository.createImport({
        id: importId,
        originalFilename: filename,
        contentType,
        gcsBucket: gcsBucketName,
        gcsObjectName: plannedObjectName,
        uploadedByUserId,
      });

      let totalRows = 0;
      let validRows = 0;
      let invalidRows = 0;
      let insertedRows = 0;
      let duplicateRows = 0;
      let gcsBytesUploaded = null;
      let gcsObjectPath = plannedObjectName;

      try {
        const [gcsResult, csvSummary] = await fanOutReadableStream(
          stream,
          [
            (gcsStream) =>
              gcsStorageAdapter.uploadStream({
                importId,
                filename,
                contentType,
                stream: gcsStream,
                timestamp: uploadTimestamp,
                metadata: {
                  uploaded_by_user_id: uploadedByUserId || undefined,
                },
              }),
            (csvStream) =>
              processOrderCsvStream({
                stream: csvStream,
                batchSize,
                errorBatchSize,
                maxSampleErrors,
                allowedStatuses,
                logger: log,
                importId,
                onProgress(counts) {
                  totalRows = counts.totalRows;
                  validRows = counts.validRows;
                  invalidRows = counts.invalidRows;
                },
                async onValidBatch(orders, { batchNumber }) {
                  try {
                    const batchResult = await orderRepository.insertOrderBatch({
                      orders,
                      importId,
                      batchNumber,
                    });
                    insertedRows += batchResult.insertedRows;
                    duplicateRows += batchResult.duplicateRows;
                  } catch (batchErr) {
                    if (batchErr && batchErr.partialBatchResult) {
                      insertedRows += batchErr.partialBatchResult.insertedRows;
                      duplicateRows += batchErr.partialBatchResult.duplicateRows;
                    }
                    throw batchErr;
                  }
                },
                async onErrorBatch(errors) {
                  await importRepository.insertImportErrors(importId, errors);
                },
              }),
          ],
          {
            onTruncated: () =>
              new AppError('Uploaded file exceeds maximum allowed size', {
                statusCode: 413,
                code: 'FILE_TOO_LARGE',
              }),
          }
        );

        gcsBytesUploaded = gcsResult.bytesUploaded;
        gcsObjectPath = gcsResult.objectName;
        totalRows = csvSummary.totalRows;
        validRows = csvSummary.validRows;
        invalidRows = csvSummary.invalidRows;

        const terminalStatus = invalidRows > 0 ? 'COMPLETED_WITH_ERRORS' : 'COMPLETED';

        await importRepository.markCompleted({
          id: importId,
          status: terminalStatus,
          fileSizeBytes: gcsBytesUploaded,
          gcsObjectName: gcsObjectPath,
          totalRows,
          validRows,
          invalidRows,
          insertedRows,
          duplicateRows,
        });

        if (log) {
          log.info(
            {
              importId,
              status: terminalStatus,
              totalRows,
              validRows,
              invalidRows,
              insertedRows,
              duplicateRows,
              gcsObjectPath,
              bytesUploaded: gcsBytesUploaded,
            },
            'Completed order CSV import'
          );
        }

        return {
          importId,
          status: terminalStatus,
          totalRows,
          validRows,
          invalidRows,
          insertedRows,
          duplicateRows,
          gcsBucket: gcsResult.bucket,
          gcsObjectPath,
          sampleErrors: csvSummary.sampleErrors,
          droppedSampleCount: csvSummary.droppedSampleCount,
        };
      } catch (err) {
        if (log) {
          log.error(
            {
              importId,
              errMessage: err.message,
              errCode: err.code,
              insertedRows,
              duplicateRows,
            },
            'Order CSV import failed'
          );
        }

        try {
          await importRepository.markFailed({
            id: importId,
            fileSizeBytes: gcsBytesUploaded,
            gcsObjectName: gcsObjectPath,
            totalRows,
            validRows,
            invalidRows,
            insertedRows,
            duplicateRows,
            errorSummary: err.message,
          });
        } catch (markErr) {
          if (log) {
            log.error(
              { importId, errMessage: markErr.message },
              'Failed to update import status to FAILED in control database'
            );
          }
        }

        throw err;
      }
    },
  };
}

module.exports = {
  createOrderImportService,
};
