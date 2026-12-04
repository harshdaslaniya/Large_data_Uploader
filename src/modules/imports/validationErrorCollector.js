/**
 * Bounded collector for row-level validation errors.
 * Flushes errors incrementally to an optional sink (`onErrorBatch`) and retains only a capped
 * sample in memory so large malformed files cannot exhaust process RAM.
 *
 * @param {{
 *   errorBatchSize?: number,
 *   maxSampleErrors?: number,
 *   onErrorBatch?: (errors: ReadonlyArray<object>) => Promise<void> | void
 * }} [options]
 */
function createValidationErrorCollector(options = {}) {
  const errorBatchSize = options.errorBatchSize ?? 500;
  const maxSampleErrors = options.maxSampleErrors ?? 50;
  const onErrorBatch = options.onErrorBatch;

  if (!Number.isInteger(errorBatchSize) || errorBatchSize < 1) {
    throw new Error('errorBatchSize must be a positive integer');
  }
  if (!Number.isInteger(maxSampleErrors) || maxSampleErrors < 0) {
    throw new Error('maxSampleErrors must be a non-negative integer');
  }

  let pendingBatch = [];
  const sampleErrors = [];
  let totalErrors = 0;
  let droppedSampleCount = 0;

  async function flush() {
    if (pendingBatch.length === 0) {
      return;
    }

    const batchToFlush = pendingBatch;
    pendingBatch = [];

    if (onErrorBatch) {
      await onErrorBatch(batchToFlush);
    }
  }

  async function record(errorEntry) {
    totalErrors += 1;

    if (sampleErrors.length < maxSampleErrors) {
      sampleErrors.push(errorEntry);
    } else {
      droppedSampleCount += 1;
    }

    if (onErrorBatch) {
      pendingBatch.push(errorEntry);
      if (pendingBatch.length >= errorBatchSize) {
        await flush();
      }
    }
  }

  function getSummary() {
    return {
      totalErrors,
      sampleErrors: sampleErrors.slice(),
      droppedSampleCount,
    };
  }

  return {
    record,
    flush,
    getSummary,
  };
}

module.exports = {
  createValidationErrorCollector,
};
