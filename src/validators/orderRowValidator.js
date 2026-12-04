const {
  DEFAULT_ALLOWED_STATUSES,
  normalizeRequiredString,
  normalizeDecimalAmount,
  normalizeOrderTimestamp,
  normalizeOrderStatus,
} = require('./orderNormalizer');

/**
 * Create a row validator for normalized CSV order records.
 * @param {{ allowedStatuses?: ReadonlyArray<string> }} [options]
 */
function createOrderRowValidator(options = {}) {
  const allowedList = options.allowedStatuses || DEFAULT_ALLOWED_STATUSES;
  const allowedStatusSet = new Set(allowedList.map((s) => String(s).trim().toUpperCase()));

  function buildError(rowNumber, rawRow, errorCode, errorMessage) {
    const rawOrderId = normalizeRequiredString(rawRow?.order_id) || null;
    const rawCustomerId = normalizeRequiredString(rawRow?.customer_id) || null;
    return {
      valid: false,
      error: {
        rowNumber,
        rawOrderId,
        rawCustomerId,
        errorCode,
        errorMessage,
      },
    };
  }

  /**
   * Validate and normalize one CSV row.
   * @param {Record<string, unknown>} rawRow
   * @param {number} rowNumber 1-based data row number (or CSV line number)
   */
  function validateRow(rawRow, rowNumber) {
    if (!rawRow || typeof rawRow !== 'object') {
      return buildError(rowNumber, {}, 'MALFORMED_ROW', 'Row is not a valid object');
    }

    const orderId = normalizeRequiredString(rawRow.order_id);
    if (!orderId) {
      return buildError(rowNumber, rawRow, 'MISSING_REQUIRED_FIELD', 'order_id is required');
    }

    const customerId = normalizeRequiredString(rawRow.customer_id);
    if (!customerId) {
      return buildError(rowNumber, rawRow, 'MISSING_REQUIRED_FIELD', 'customer_id is required');
    }

    const rawDate = normalizeRequiredString(rawRow.order_date);
    if (!rawDate) {
      return buildError(rowNumber, rawRow, 'MISSING_REQUIRED_FIELD', 'order_date is required');
    }
    const orderDate = normalizeOrderTimestamp(rawDate);
    if (!orderDate) {
      return buildError(rowNumber, rawRow, 'INVALID_ORDER_DATE', 'order_date is not a valid timestamp');
    }

    const rawAmount = normalizeRequiredString(rawRow.order_amount);
    if (!rawAmount) {
      return buildError(rowNumber, rawRow, 'MISSING_REQUIRED_FIELD', 'order_amount is required');
    }
    const orderAmount = normalizeDecimalAmount(rawAmount);
    if (orderAmount === null) {
      return buildError(
        rowNumber,
        rawRow,
        'INVALID_ORDER_AMOUNT',
        'order_amount must be a non-negative decimal with at most 10 integer digits and 2 decimal places'
      );
    }

    const rawStatus = normalizeRequiredString(rawRow.status);
    if (!rawStatus) {
      return buildError(rowNumber, rawRow, 'MISSING_REQUIRED_FIELD', 'status is required');
    }
    const status = normalizeOrderStatus(rawStatus, allowedStatusSet);
    if (!status) {
      return buildError(
        rowNumber,
        rawRow,
        'INVALID_ORDER_STATUS',
        `status must be one of: ${Array.from(allowedStatusSet).join(', ')}`
      );
    }

    return {
      valid: true,
      order: {
        order_id: orderId,
        customer_id: customerId,
        order_date: orderDate,
        order_amount: orderAmount,
        status,
      },
    };
  }

  return {
    allowedStatuses: Array.from(allowedStatusSet),
    validateRow,
  };
}

module.exports = {
  createOrderRowValidator,
};
