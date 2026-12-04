const DEFAULT_ALLOWED_STATUSES = Object.freeze([
  'PENDING',
  'PROCESSING',
  'PAID',
  'SHIPPED',
  'DELIVERED',
  'COMPLETED',
  'CANCELLED',
  'REFUNDED',
  'FAILED',
]);

// Matches NUMERIC(12, 2): up to 10 integer digits and up to 2 decimal places, non-negative.
const DECIMAL_STRING_REGEX = /^\+?(?:(\d+)(?:\.(\d*))?|\.(\d+))$/;
const ISO_DATE_PREFIX_REGEX = /^(\d{4})-(\d{2})-(\d{2})(?:$|[T\s])/;
const NUMERIC_MAX_INTEGER_DIGITS = 10;
const NUMERIC_MAX_SCALE = 2;

function normalizeRequiredString(value) {
  if (value === undefined || value === null) {
    return '';
  }
  return String(value).trim();
}

/**
 * Normalize a non-negative decimal string for PostgreSQL `NUMERIC(12, 2)` without floating-point math.
 * Returns normalized string (e.g. "149.9" -> "149.90", "42" -> "42.00") or null if invalid.
 * @param {unknown} rawValue
 * @returns {string | null}
 */
function normalizeDecimalAmount(rawValue) {
  const raw = normalizeRequiredString(rawValue);
  if (!raw) {
    return null;
  }

  const match = raw.match(DECIMAL_STRING_REGEX);
  if (!match) {
    return null;
  }

  const intPartRaw = match[1] ?? '0';
  const fracPartRaw = match[2] ?? match[3] ?? '';

  // Reject trailing dot with no digits anywhere (e.g. ".")
  if (match[1] === undefined && fracPartRaw === '') {
    return null;
  }

  // Strip leading zeros while keeping single "0"
  const intPart = intPartRaw.replace(/^0+(?=\d)/, '');
  if (intPart.length > NUMERIC_MAX_INTEGER_DIGITS) {
    return null;
  }

  // Strip trailing zeros beyond scale 2; reject precision > 2 decimal places
  const significantFrac = fracPartRaw.replace(/0+$/, '');
  if (significantFrac.length > NUMERIC_MAX_SCALE) {
    return null;
  }

  const paddedFrac = significantFrac.padEnd(NUMERIC_MAX_SCALE, '0');
  return `${intPart}.${paddedFrac}`;
}

/**
 * Parse and normalize a timestamp string into a UTC ISO-8601 string.
 * Guards against JS Date calendar rollover (e.g. 2026-02-30 -> March 2).
 * @param {unknown} rawValue
 * @returns {string | null}
 */
function normalizeOrderTimestamp(rawValue) {
  const raw = normalizeRequiredString(rawValue);
  if (!raw) {
    return null;
  }

  // Reject pure numeric strings like "12345" that Date.parse might misinterpret as years/months
  if (/^\d+$/.test(raw)) {
    return null;
  }

  const isoPrefixMatch = raw.match(ISO_DATE_PREFIX_REGEX);
  if (isoPrefixMatch) {
    const year = Number(isoPrefixMatch[1]);
    const month = Number(isoPrefixMatch[2]);
    const day = Number(isoPrefixMatch[3]);
    const calendarCheck = new Date(Date.UTC(year, month - 1, day));
    if (
      calendarCheck.getUTCFullYear() !== year ||
      calendarCheck.getUTCMonth() + 1 !== month ||
      calendarCheck.getUTCDate() !== day
    ) {
      return null;
    }
  }

  const parsedMs = Date.parse(raw);
  if (!Number.isFinite(parsedMs)) {
    return null;
  }

  return new Date(parsedMs).toISOString();
}

/**
 * Normalize an order status string (trimmed, uppercased) and check against allowed values.
 * @param {unknown} rawValue
 * @param {ReadonlySet<string>} [allowedStatusSet]
 * @returns {string | null}
 */
function normalizeOrderStatus(rawValue, allowedStatusSet) {
  const normalized = normalizeRequiredString(rawValue).toUpperCase();
  if (!normalized) {
    return null;
  }

  if (allowedStatusSet && !allowedStatusSet.has(normalized)) {
    return null;
  }

  return normalized;
}

module.exports = {
  DEFAULT_ALLOWED_STATUSES,
  normalizeRequiredString,
  normalizeDecimalAmount,
  normalizeOrderTimestamp,
  normalizeOrderStatus,
};
