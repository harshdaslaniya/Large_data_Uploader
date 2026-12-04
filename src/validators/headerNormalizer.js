const { AppError } = require('../middlewares/errorHandler');

const REQUIRED_ORDER_HEADERS = Object.freeze([
  'order_id',
  'customer_id',
  'order_date',
  'order_amount',
  'status',
]);

// Assessment prompt contains a known typo ("order_amout"); alias it cleanly to "order_amount".
const HEADER_ALIASES = Object.freeze({
  order_amout: 'order_amount',
});

/**
 * Normalize a single CSV header name (strips UTF-8 BOM, trims whitespace, lowercases, applies aliases).
 * @param {unknown} rawHeader
 * @returns {string}
 */
function normalizeHeaderName(rawHeader) {
  const cleaned = String(rawHeader ?? '')
    .replace(/^\uFEFF/, '')
    .trim()
    .toLowerCase();

  return HEADER_ALIASES[cleaned] || cleaned;
}

/**
 * Normalize raw CSV headers and assert all required columns are present without duplicates.
 * Throws a file-level AppError (400) if headers are empty, duplicated, or missing required columns.
 * @param {ReadonlyArray<unknown>} rawHeaders
 * @returns {string[]}
 */
function normalizeAndValidateHeaders(rawHeaders) {
  if (!Array.isArray(rawHeaders) || rawHeaders.length === 0) {
    throw new AppError('CSV file has no header row', {
      statusCode: 400,
      code: 'EMPTY_FILE',
    });
  }

  const normalizedHeaders = [];
  const seen = new Set();
  const duplicates = [];

  for (const rawHeader of rawHeaders) {
    const normalized = normalizeHeaderName(rawHeader);
    if (!normalized) {
      throw new AppError('CSV header contains an empty column name', {
        statusCode: 400,
        code: 'INVALID_CSV_HEADERS',
      });
    }
    if (seen.has(normalized)) {
      duplicates.push(normalized);
    }
    seen.add(normalized);
    normalizedHeaders.push(normalized);
  }

  if (duplicates.length > 0) {
    throw new AppError(
      `Duplicate CSV header column(s): ${Array.from(new Set(duplicates)).join(', ')}`,
      {
        statusCode: 400,
        code: 'DUPLICATE_CSV_HEADERS',
        details: { duplicates: Array.from(new Set(duplicates)) },
      }
    );
  }

  const missingHeaders = REQUIRED_ORDER_HEADERS.filter((required) => !seen.has(required));
  if (missingHeaders.length > 0) {
    throw new AppError(`Missing required CSV header(s): ${missingHeaders.join(', ')}`, {
      statusCode: 400,
      code: 'MISSING_CSV_HEADERS',
      details: { missingHeaders },
    });
  }

  return normalizedHeaders;
}

module.exports = {
  REQUIRED_ORDER_HEADERS,
  HEADER_ALIASES,
  normalizeHeaderName,
  normalizeAndValidateHeaders,
};
