const { parse } = require('csv-parse');
const { AppError } = require('../../middlewares/errorHandler');
const { normalizeAndValidateHeaders } = require('../../validators/headerNormalizer');
const { createOrderRowValidator } = require('../../validators/orderRowValidator');
const { createValidationErrorCollector } = require('./validationErrorCollector');

/**
 * Stream, parse, normalize, and validate an orders CSV Readable stream in bounded batches.
 *
 * Uses `for await` over `csv-parse` so Node.js stream backpressure pauses upstream reads
 * while `onValidBatch` / `onErrorBatch` run, keeping memory usage O(batchSize).
 *
 * @param {{
 *   stream: import('stream').Readable,
 *   batchSize?: number,
 *   errorBatchSize?: number,
 *   maxSampleErrors?: number,
 *   allowedStatuses?: ReadonlyArray<string>,
 *   onValidBatch?: (orders: ReadonlyArray<object>, meta: { batchNumber: number }) => Promise<void> | void,
 *   onErrorBatch?: (errors: ReadonlyArray<object>) => Promise<void> | void,
 *   onProgress?: (counts: { totalRows: number, validRows: number, invalidRows: number }) => void,
 *   logger?: import('pino').Logger,
 *   importId?: string
 * }} options
 */
async function processOrderCsvStream(options) {
  const {
    stream,
    batchSize = 500,
    errorBatchSize = 500,
    maxSampleErrors = 50,
    allowedStatuses,
    onValidBatch,
    onErrorBatch,
    onProgress,
    logger,
    importId,
  } = options || {};

  if (!stream || typeof stream.pipe !== 'function') {
    throw new AppError('A readable CSV stream is required', {
      statusCode: 400,
      code: 'INVALID_STREAM',
    });
  }
  if (!Number.isInteger(batchSize) || batchSize < 1) {
    throw new Error('batchSize must be a positive integer');
  }

  const validator = createOrderRowValidator({ allowedStatuses });
  const errorCollector = createValidationErrorCollector({
    errorBatchSize,
    maxSampleErrors,
    onErrorBatch,
  });

  let headerObserved = false;
  const parser = parse({
    bom: true,
    skip_empty_lines: true,
    relax_quotes: false,
    columns(rawHeaders) {
      headerObserved = true;
      return normalizeAndValidateHeaders(rawHeaders);
    },
  });

  const onSourceError = (err) => {
    if (!parser.destroyed) {
      parser.destroy(err);
    }
  };
  stream.on('error', onSourceError);
  stream.pipe(parser);

  let totalRows = 0;
  let validRows = 0;
  let invalidRows = 0;
  let batchCount = 0;
  let validBatch = [];

  async function flushValidBatch() {
    if (validBatch.length === 0) {
      return;
    }

    const batchToProcess = validBatch;
    validBatch = [];
    batchCount += 1;

    if (onValidBatch) {
      await onValidBatch(batchToProcess, { batchNumber: batchCount });
    }
  }

  try {
    for await (const rawRow of parser) {
      totalRows += 1;
      const validation = validator.validateRow(rawRow, totalRows);

      if (validation.valid) {
        validRows += 1;
        validBatch.push(validation.order);
      } else {
        invalidRows += 1;
      }

      if (onProgress) {
        onProgress({ totalRows, validRows, invalidRows });
      }

      if (validation.valid) {
        if (validBatch.length >= batchSize) {
          await flushValidBatch();
        }
      } else {
        await errorCollector.record(validation.error);
      }
    }

    if (!headerObserved || totalRows === 0) {
      throw new AppError('CSV file is empty or contains no order rows', {
        statusCode: 400,
        code: 'EMPTY_FILE',
      });
    }

    await flushValidBatch();
    await errorCollector.flush();

    const errorSummary = errorCollector.getSummary();

    if (logger) {
      logger.info(
        {
          importId,
          totalRows,
          validRows,
          invalidRows,
          batchCount,
        },
        'Completed streaming CSV order processing'
      );
    }

    return {
      totalRows,
      validRows,
      invalidRows,
      batchCount,
      sampleErrors: errorSummary.sampleErrors,
      droppedSampleCount: errorSummary.droppedSampleCount,
    };
  } catch (err) {
    if (!stream.destroyed) {
      stream.destroy();
    }

    if (err instanceof AppError) {
      throw err;
    }

    if (err && typeof err.code === 'string' && err.code.startsWith('CSV_')) {
      throw new AppError(`Malformed CSV structure: ${err.message}`, {
        statusCode: 400,
        code: 'MALFORMED_CSV',
        details: { csvErrorCode: err.code },
      });
    }

    throw err;
  } finally {
    stream.off('error', onSourceError);
    if (!parser.destroyed) {
      parser.destroy();
    }
  }
}

module.exports = {
  processOrderCsvStream,
};
