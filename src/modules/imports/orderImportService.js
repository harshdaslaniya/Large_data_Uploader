const crypto = require('crypto');
const { buildObjectName } = require('../../infrastructure/gcs/gcsAdapter');
const { processOrderCsvStream } = require('./csvOrderProcessor');
const { fanOutReadableStream } = require('../../utils/streamFanout');
const { isPermanentImportError } = require('./importErrorClassifier');
const { AppError } = require('../../middlewares/errorHandler');

/**
 * Orchestrate CSV order imports in both synchronous mode (`ingestOrderCsvStream`)
 * and decoupled queue-backed mode (`enqueueOrderCsvUpload` + `processQueuedImport`).
 *
 * @param {{
 *   gcsStorageAdapter: { uploadStream: Function, createReadStream?: Function },
 *   gcsBucketName: string,
 *   importRepository: ReturnType<import('./importRepository').createImportRepository>,
 *   orderRepository: ReturnType<import('../orders/orderRepository').createOrderRepository>,
 *   importQueue?: { enqueueImportJob: Function },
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
  importQueue,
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

  async function streamCsvAndPersist({ importId, csvStream, log }) {
    let totalRows = 0;
    let validRows = 0;
    let invalidRows = 0;
    let insertedRows = 0;
    let duplicateRows = 0;

    try {
      const csvSummary = await processOrderCsvStream({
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
      });

      totalRows = csvSummary.totalRows;
      validRows = csvSummary.validRows;
      invalidRows = csvSummary.invalidRows;

      return {
        totalRows,
        validRows,
        invalidRows,
        insertedRows,
        duplicateRows,
        sampleErrors: csvSummary.sampleErrors,
        droppedSampleCount: csvSummary.droppedSampleCount,
      };
    } catch (err) {
      err.partialImportCounts = {
        totalRows,
        validRows,
        invalidRows,
        insertedRows,
        duplicateRows,
      };
      throw err;
    }
  }

  return {
    /**
     * Async Stage 1 (API): Create UPLOADING record, stream CSV directly to GCS without
     * buffering in memory, transition to QUEUED, and enqueue a BullMQ job keyed by importId.
     */
    async enqueueOrderCsvUpload({
      filename,
      contentType = 'text/csv',
      stream,
      uploadedByUserId = null,
      requestId,
      logger: reqLogger,
    }) {
      if (!importQueue || typeof importQueue.enqueueImportJob !== 'function') {
        throw new Error('importQueue.enqueueImportJob is required for enqueueOrderCsvUpload');
      }

      const log = reqLogger || logger;
      const importId = crypto.randomUUID();
      const uploadTimestamp = new Date();
      const plannedObjectName = buildObjectName({
        importId,
        filename,
        timestamp: uploadTimestamp,
      });

      await importRepository.createImport({
        id: importId,
        originalFilename: filename,
        contentType,
        gcsBucket: gcsBucketName,
        gcsObjectName: plannedObjectName,
        uploadedByUserId,
        status: 'UPLOADING',
      });

      let gcsResult;
      try {
        gcsResult = await gcsStorageAdapter.uploadStream({
          importId,
          filename,
          contentType,
          stream,
          timestamp: uploadTimestamp,
          metadata: {
            uploaded_by_user_id: uploadedByUserId || undefined,
          },
        });
      } catch (uploadErr) {
        try {
          await importRepository.markUploadFailed({
            id: importId,
            errorSummary: uploadErr.message,
          });
        } catch (markErr) {
          if (log) {
            log.error(
              { importId, errMessage: markErr.message },
              'Failed to record UPLOAD_FAILED status in control database'
            );
          }
        }
        throw uploadErr;
      }

      await importRepository.markQueued({
        id: importId,
        fileSizeBytes: gcsResult.bytesUploaded,
        gcsObjectName: gcsResult.objectName,
      });

      let jobResult;
      try {
        jobResult = await importQueue.enqueueImportJob({
          importId,
          gcsBucket: gcsResult.bucket,
          gcsObjectPath: gcsResult.objectName,
          originalFilename: filename,
          contentType,
          uploadedByUserId,
        });
      } catch (queueErr) {
        if (log) {
          log.error(
            { importId, requestId, errMessage: queueErr.message },
            'Failed to enqueue import job to BullMQ'
          );
        }

        try {
          await importRepository.markFailed({
            id: importId,
            fileSizeBytes: gcsResult.bytesUploaded,
            gcsObjectName: gcsResult.objectName,
            errorSummary: `Queue enqueue failed: ${queueErr.message}`,
          });
        } catch (markErr) {
          if (log) {
            log.error(
              { importId, errMessage: markErr.message },
              'Failed to mark import FAILED after queue enqueue error'
            );
          }
        }

        throw new AppError(`Failed to enqueue import job: ${queueErr.message}`, {
          statusCode: 503,
          code: 'QUEUE_ENQUEUE_FAILED',
        });
      }

      if (log) {
        log.info(
          {
            importId,
            requestId,
            jobId: jobResult.jobId,
            queueName: jobResult.queueName,
            gcsObjectPath: gcsResult.objectName,
            bytesUploaded: gcsResult.bytesUploaded,
          },
          'Uploaded CSV to GCS and queued background import job'
        );
      }

      return {
        importId,
        status: 'QUEUED',
        originalFilename: filename,
        contentType,
        fileSizeBytes: gcsResult.bytesUploaded,
        gcsBucket: gcsResult.bucket,
        gcsObjectPath: gcsResult.objectName,
        jobId: jobResult.jobId,
        queueName: jobResult.queueName,
      };
    },

    /**
     * Async Stage 2 (Worker): Atomically claim an import, stream CSV from GCS,
     * validate and persist in sharded batches, and handle retryable vs. permanent failures.
     */
    async processQueuedImport({
      importId,
      attemptNumber = 1,
      willRetry = false,
      logger: jobLogger,
    }) {
      const log = jobLogger || logger;
      if (typeof gcsStorageAdapter.createReadStream !== 'function') {
        throw new Error('gcsStorageAdapter.createReadStream is required for processQueuedImport');
      }

      const retryCount = Math.max(0, attemptNumber - 1);
      const claimed = await importRepository.claimForProcessing({
        id: importId,
        retryCount,
      });

      if (!claimed) {
        const existing = await importRepository.findImportById(importId);
        if (!existing) {
          throw new AppError(`Import "${importId}" not found`, {
            statusCode: 404,
            code: 'IMPORT_NOT_FOUND',
          });
        }

        if (existing.status === 'COMPLETED' || existing.status === 'COMPLETED_WITH_ERRORS') {
          if (log) {
            log.info(
              { importId, status: existing.status },
              'Import already completed; skipping duplicate job execution'
            );
          }
          return {
            importId,
            status: existing.status,
            skippedAlreadyCompleted: true,
            totalRows: existing.total_rows,
            validRows: existing.valid_rows,
            invalidRows: existing.invalid_rows,
            insertedRows: existing.inserted_rows,
            duplicateRows: existing.duplicate_rows,
            gcsBucket: existing.gcs_bucket,
            gcsObjectPath: existing.gcs_object_name,
          };
        }

        throw new AppError(
          `Import "${importId}" is in status "${existing.status}" and cannot be processed`,
          {
            statusCode: 400,
            code: existing.status === 'UPLOAD_FAILED' ? 'UPLOAD_FAILED' : 'INVALID_IMPORT_STATE',
          }
        );
      }

      try {
        const csvStream = gcsStorageAdapter.createReadStream({
          objectName: claimed.gcs_object_name,
        });

        const summary = await streamCsvAndPersist({
          importId,
          csvStream,
          log,
        });

        const terminalStatus =
          summary.invalidRows > 0 ? 'COMPLETED_WITH_ERRORS' : 'COMPLETED';

        await importRepository.markCompleted({
          id: importId,
          status: terminalStatus,
          fileSizeBytes: claimed.file_size_bytes,
          gcsObjectName: claimed.gcs_object_name,
          totalRows: summary.totalRows,
          validRows: summary.validRows,
          invalidRows: summary.invalidRows,
          insertedRows: summary.insertedRows,
          duplicateRows: summary.duplicateRows,
        });

        if (log) {
          log.info(
            {
              importId,
              attemptNumber,
              status: terminalStatus,
              totalRows: summary.totalRows,
              validRows: summary.validRows,
              invalidRows: summary.invalidRows,
              insertedRows: summary.insertedRows,
              duplicateRows: summary.duplicateRows,
            },
            'Completed queued order CSV import'
          );
        }

        return {
          importId,
          status: terminalStatus,
          skippedAlreadyCompleted: false,
          totalRows: summary.totalRows,
          validRows: summary.validRows,
          invalidRows: summary.invalidRows,
          insertedRows: summary.insertedRows,
          duplicateRows: summary.duplicateRows,
          gcsBucket: claimed.gcs_bucket,
          gcsObjectPath: claimed.gcs_object_name,
          sampleErrors: summary.sampleErrors,
          droppedSampleCount: summary.droppedSampleCount,
        };
      } catch (err) {
        const counts = err.partialImportCounts || {
          totalRows: 0,
          validRows: 0,
          invalidRows: 0,
          insertedRows: 0,
          duplicateRows: 0,
        };

        const permanent = isPermanentImportError(err);
        err.isPermanent = permanent;
        const retryExpected = Boolean(willRetry) && !permanent;

        try {
          if (retryExpected) {
            await importRepository.recordRetryableFailure({
              id: importId,
              retryCount: attemptNumber,
              fileSizeBytes: claimed.file_size_bytes,
              gcsObjectName: claimed.gcs_object_name,
              totalRows: counts.totalRows,
              validRows: counts.validRows,
              invalidRows: counts.invalidRows,
              insertedRows: counts.insertedRows,
              duplicateRows: counts.duplicateRows,
              errorSummary: err.message,
            });
          } else {
            await importRepository.markFailed({
              id: importId,
              fileSizeBytes: claimed.file_size_bytes,
              gcsObjectName: claimed.gcs_object_name,
              totalRows: counts.totalRows,
              validRows: counts.validRows,
              invalidRows: counts.invalidRows,
              insertedRows: counts.insertedRows,
              duplicateRows: counts.duplicateRows,
              retryCount,
              errorSummary: err.message,
            });
          }
        } catch (stateErr) {
          if (log) {
            log.error(
              { importId, attemptNumber, errMessage: stateErr.message },
              'Failed to record queued import failure state in control database'
            );
          }
        }

        throw err;
      }
    },

    /**
     * Synchronous streaming ingestion (preserved for Milestone 6/7 compatibility until Milestone 8C).
     */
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
