const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { Readable } = require('stream');
const { createLogger } = require('../src/utils/logger');
const { processOrderCsvStream } = require('../src/modules/imports/csvOrderProcessor');

function* generateOrderCsvChunks(rowCount, { header = 'order_id,customer_id,order_date,order_amount,status' } = {}) {
  yield `${header}\n`;
  for (let i = 1; i <= rowCount; i += 1) {
    yield `ord-${i},cust_${(i % 250) + 1},2026-12-01T10:15:00Z,${(i % 500) + 1}.25,COMPLETED\n`;
  }
}

describe('Streaming CSV Order Processor', () => {
  const logger = createLogger({ level: 'silent' });

  it('processes valid CSV streams and delivers bounded batches', async () => {
    const csv = [
      '\uFEFForder_id,customer_id,order_date,order_amount,status',
      'ord-1,cust_1,2026-12-01T10:00:00Z,100.5,pending',
      'ord-2,cust_2,2026-12-01T11:00:00Z,25,PAID',
      'ord-3,cust_1,2026-12-01T12:00:00Z,19.99,completed',
    ].join('\n');

    const receivedBatches = [];
    const summary = await processOrderCsvStream({
      stream: Readable.from([csv]),
      batchSize: 2,
      logger,
      async onValidBatch(batch, meta) {
        receivedBatches.push({ batchNumber: meta.batchNumber, size: batch.length, rows: batch });
      },
    });

    assert.equal(summary.totalRows, 3);
    assert.equal(summary.validRows, 3);
    assert.equal(summary.invalidRows, 0);
    assert.equal(summary.batchCount, 2);
    assert.deepEqual(
      receivedBatches.map((b) => ({ batchNumber: b.batchNumber, size: b.size })),
      [
        { batchNumber: 1, size: 2 },
        { batchNumber: 2, size: 1 },
      ]
    );
    assert.equal(receivedBatches[0].rows[0].order_amount, '100.50');
    assert.equal(receivedBatches[0].rows[0].status, 'PENDING');
  });

  it('supports the assessment typo header alias order_amout', async () => {
    const csv = [
      'order_id,customer_id,order_date,order_amout,status',
      'ord-10,cust_10,2026-12-02T08:00:00Z,75.40,PROCESSING',
    ].join('\n');

    const orders = [];
    const summary = await processOrderCsvStream({
      stream: Readable.from([csv]),
      onValidBatch(batch) {
        orders.push(...batch);
      },
    });

    assert.equal(summary.validRows, 1);
    assert.equal(orders[0].order_amount, '75.40');
  });

  it('skips and records row-level errors without aborting valid rows', async () => {
    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      'ord-1,cust_1,2026-12-01T10:00:00Z,49.99,COMPLETED',
      'ord-2,cust_2,not-a-timestamp,49.99,COMPLETED',
      'ord-3,cust_3,2026-12-01T10:00:00Z,-5.00,COMPLETED',
      'ord-4,,2026-12-01T10:00:00Z,12.00,COMPLETED',
      'ord-5,cust_5,2026-12-01T10:00:00Z,12.00,UNKNOWN_STATE',
      'ord-6,cust_6,2026-12-01T10:00:00Z,80.00,SHIPPED',
    ].join('\n');

    const validOrderIds = [];
    const flushedErrors = [];

    const summary = await processOrderCsvStream({
      stream: Readable.from([csv]),
      batchSize: 10,
      errorBatchSize: 2,
      maxSampleErrors: 3,
      onValidBatch(batch) {
        validOrderIds.push(...batch.map((o) => o.order_id));
      },
      onErrorBatch(errors) {
        flushedErrors.push(errors.map((e) => e.errorCode));
      },
    });

    assert.equal(summary.totalRows, 6);
    assert.equal(summary.validRows, 2);
    assert.equal(summary.invalidRows, 4);
    assert.deepEqual(validOrderIds, ['ord-1', 'ord-6']);
    assert.equal(summary.sampleErrors.length, 3);
    assert.equal(summary.droppedSampleCount, 1);
    assert.deepEqual(flushedErrors, [
      ['INVALID_ORDER_DATE', 'INVALID_ORDER_AMOUNT'],
      ['MISSING_REQUIRED_FIELD', 'INVALID_ORDER_STATUS'],
    ]);
  });

  it('throws file-level errors for empty files, header-only files, missing headers, and malformed CSV', async () => {
    await assert.rejects(
      () => processOrderCsvStream({ stream: Readable.from(['']) }),
      (err) => err.code === 'EMPTY_FILE' && err.statusCode === 400
    );

    await assert.rejects(
      () =>
        processOrderCsvStream({
          stream: Readable.from(['order_id,customer_id,order_date,order_amount,status\n']),
        }),
      (err) => err.code === 'EMPTY_FILE' && err.statusCode === 400
    );

    await assert.rejects(
      () =>
        processOrderCsvStream({
          stream: Readable.from(['order_id,customer_id\n1,2\n']),
        }),
      (err) => err.code === 'MISSING_CSV_HEADERS' && err.statusCode === 400
    );

    const malformedQuotes = [
      'order_id,customer_id,order_date,order_amount,status',
      '"unclosed-quote,cust_1,2026-12-01T10:00:00Z,10.00,PAID',
    ].join('\n');
    await assert.rejects(
      () => processOrderCsvStream({ stream: Readable.from([malformedQuotes]) }),
      (err) => err.code === 'MALFORMED_CSV' && err.statusCode === 400
    );

    const inconsistentColumns = [
      'order_id,customer_id,order_date,order_amount,status',
      'ord-1,cust_1,2026-12-01T10:00:00Z',
    ].join('\n');
    await assert.rejects(
      () => processOrderCsvStream({ stream: Readable.from([inconsistentColumns]) }),
      (err) => err.code === 'MALFORMED_CSV' && err.statusCode === 400
    );
  });

  it('streams ~10,000 rows in bounded batches without retaining all rows in memory', async () => {
    const totalExpected = 10000;
    const batchSize = 500;
    let maxObservedBatchSize = 0;
    let totalProcessedInBatches = 0;

    const summary = await processOrderCsvStream({
      stream: Readable.from(generateOrderCsvChunks(totalExpected)),
      batchSize,
      maxSampleErrors: 20,
      logger,
      async onValidBatch(batch) {
        if (batch.length > maxObservedBatchSize) {
          maxObservedBatchSize = batch.length;
        }
        totalProcessedInBatches += batch.length;
      },
    });

    assert.equal(summary.totalRows, totalExpected);
    assert.equal(summary.validRows, totalExpected);
    assert.equal(summary.invalidRows, 0);
    assert.equal(summary.batchCount, totalExpected / batchSize);
    assert.equal(maxObservedBatchSize, batchSize);
    assert.equal(totalProcessedInBatches, totalExpected);
  });
});
