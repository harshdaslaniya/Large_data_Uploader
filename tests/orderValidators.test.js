const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const {
  normalizeHeaderName,
  normalizeAndValidateHeaders,
} = require('../src/validators/headerNormalizer');
const {
  normalizeDecimalAmount,
  normalizeOrderTimestamp,
  normalizeOrderStatus,
} = require('../src/validators/orderNormalizer');
const { createOrderRowValidator } = require('../src/validators/orderRowValidator');

describe('CSV Header & Order Field Validators', () => {
  it('normalizes headers, strips UTF-8 BOM, and aliases order_amout -> order_amount', () => {
    assert.equal(normalizeHeaderName('\uFEFF Order_ID '), 'order_id');
    assert.equal(normalizeHeaderName('order_amout'), 'order_amount');

    const headers = normalizeAndValidateHeaders([
      '\uFEFForder_id',
      'customer_id',
      'order_date',
      'order_amout',
      'status',
      'extra_note',
    ]);

    assert.deepEqual(headers, [
      'order_id',
      'customer_id',
      'order_date',
      'order_amount',
      'status',
      'extra_note',
    ]);
  });

  it('throws file-level AppError on missing or duplicate headers', () => {
    assert.throws(
      () => normalizeAndValidateHeaders(['order_id', 'customer_id']),
      (err) =>
        err.code === 'MISSING_CSV_HEADERS' &&
        err.statusCode === 400 &&
        /order_date/.test(err.message)
    );

    assert.throws(
      () =>
        normalizeAndValidateHeaders([
          'order_id',
          'customer_id',
          'order_date',
          'order_amount',
          'order_amout',
          'status',
        ]),
      (err) => err.code === 'DUPLICATE_CSV_HEADERS' && err.statusCode === 400
    );
  });

  it('normalizes decimal amounts using exact string logic without floating-point drift', () => {
    assert.equal(normalizeDecimalAmount('149.99'), '149.99');
    assert.equal(normalizeDecimalAmount(' 42 '), '42.00');
    assert.equal(normalizeDecimalAmount('00019.9'), '19.90');
    assert.equal(normalizeDecimalAmount('.5'), '0.50');
    assert.equal(normalizeDecimalAmount('10.2500'), '10.25');
    assert.equal(normalizeDecimalAmount('0'), '0.00');

    // Invalid decimals
    assert.equal(normalizeDecimalAmount('-10.00'), null);
    assert.equal(normalizeDecimalAmount('12.345'), null);
    assert.equal(normalizeDecimalAmount('1e5'), null);
    assert.equal(normalizeDecimalAmount('$12.00'), null);
    assert.equal(normalizeDecimalAmount('abc'), null);
    assert.equal(normalizeDecimalAmount('12345678901.00'), null); // > 10 integer digits
  });

  it('normalizes valid timestamps and rejects invalid or rolled-over calendar dates', () => {
    assert.equal(
      normalizeOrderTimestamp('2026-12-01T10:15:00Z'),
      '2026-12-01T10:15:00.000Z'
    );
    assert.equal(
      normalizeOrderTimestamp('2026-12-01T10:15:00+05:30'),
      '2026-12-01T04:45:00.000Z'
    );

    assert.equal(normalizeOrderTimestamp('not-a-date'), null);
    assert.equal(normalizeOrderTimestamp('123456'), null);
    assert.equal(normalizeOrderTimestamp('2026-02-30T10:00:00Z'), null);
  });

  it('normalizes allowed order statuses and validates full rows cleanly', () => {
    const validator = createOrderRowValidator();

    const valid = validator.validateRow(
      {
        order_id: ' ord-1 ',
        customer_id: ' cust_1001 ',
        order_date: '2026-12-01T10:15:00Z',
        order_amount: ' 99.5 ',
        status: ' completed ',
      },
      1
    );

    assert.equal(valid.valid, true);
    assert.deepEqual(valid.order, {
      order_id: 'ord-1',
      customer_id: 'cust_1001',
      order_date: '2026-12-01T10:15:00.000Z',
      order_amount: '99.50',
      status: 'COMPLETED',
    });

    const missingCustomer = validator.validateRow(
      {
        order_id: 'ord-2',
        customer_id: '   ',
        order_date: '2026-12-01T10:15:00Z',
        order_amount: '10.00',
        status: 'PENDING',
      },
      2
    );
    assert.equal(missingCustomer.valid, false);
    assert.equal(missingCustomer.error.errorCode, 'MISSING_REQUIRED_FIELD');

    const badStatus = validator.validateRow(
      {
        order_id: 'ord-3',
        customer_id: 'cust_1',
        order_date: '2026-12-01T10:15:00Z',
        order_amount: '10.00',
        status: 'MYSTERY_STATUS',
      },
      3
    );
    assert.equal(badStatus.valid, false);
    assert.equal(badStatus.error.errorCode, 'INVALID_ORDER_STATUS');
    assert.equal(normalizeOrderStatus('paid', new Set(['PAID'])), 'PAID');
  });
});
