const PERMANENT_ERROR_CODES = new Set([
  'EMPTY_FILE',
  'INVALID_CSV_HEADERS',
  'MISSING_CSV_HEADERS',
  'DUPLICATE_CSV_HEADERS',
  'MALFORMED_CSV',
  'INVALID_STREAM',
  'INVALID_SHARD_KEY',
  'INVALID_VIRTUAL_SHARD',
  'IMPORT_NOT_FOUND',
  'UPLOAD_FAILED',
  'GCS_OBJECT_NOT_FOUND',
  'GCS_ACCESS_DENIED',
  'SHARD_NOT_FOUND',
  'SHARD_INACTIVE',
  'SHARD_READ_ONLY',
  'PHYSICAL_SHARD_UNAVAILABLE',
]);

const TRANSIENT_ERROR_CODES = new Set([
  'GCS_UPLOAD_FAILED',
  'GCS_READ_FAILED',
  'SHARD_MIGRATING',
  'QUEUE_ENQUEUE_FAILED',
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
  'ENOTFOUND',
  'UND_ERR_CONNECT_TIMEOUT',
]);

// PostgreSQL SQLSTATE codes safe to retry
const TRANSIENT_PG_CODES = new Set([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '53300', // too_many_connections
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
]);

/**
 * Classify whether an import processing error is permanent (must not be retried)
 * or transient (eligible for exponential backoff retry).
 * @param {unknown} err
 * @returns {boolean}
 */
function isPermanentImportError(err) {
  if (!err || typeof err !== 'object') {
    return false;
  }

  const code = typeof err.code === 'string' ? err.code : '';
  if (PERMANENT_ERROR_CODES.has(code)) {
    return true;
  }
  if (TRANSIENT_ERROR_CODES.has(code) || TRANSIENT_PG_CODES.has(code) || code.startsWith('08')) {
    return false;
  }

  // Non-transient PostgreSQL data/schema constraint codes (22* data exception, 23502/23514 constraints, 42* syntax/schema)
  if (code.startsWith('22') || code === '23502' || code === '23514' || code.startsWith('42')) {
    return true;
  }

  // HTTP-style 4xx AppErrors or numeric Google API 4xx status codes (except 408 timeout and 429 rate limit)
  const statusCode = Number(err.statusCode ?? (typeof err.code === 'number' ? err.code : NaN));
  if (Number.isInteger(statusCode) && statusCode >= 400 && statusCode < 500) {
    return statusCode !== 408 && statusCode !== 429;
  }

  return false;
}

module.exports = {
  PERMANENT_ERROR_CODES,
  TRANSIENT_ERROR_CODES,
  isPermanentImportError,
};
