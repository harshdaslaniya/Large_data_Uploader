const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { createLogger } = require('../src/utils/logger');
const { createOrderRepository } = require('../src/modules/orders/orderRepository');

describe('Order Repository (Batch Grouping, Decimal Preservation & Rollback)', () => {
  const logger = createLogger({ level: 'silent' });

  it('groups batch orders by physical shard, preserves string decimals, and commits each shard TX', async () => {
    const executedQueries = [];

    function makeFakePool(shardName) {
      return {
        async connect() {
          return {
            async query(sql, params) {
              executedQueries.push({ shardName, sql: sql.trim(), params });
              if (sql.includes('INSERT INTO orders')) {
                // Simulate 1 duplicate on shard_1 if 2 rows attempted
                const ids = params[0];
                const returned = ids.length > 1 ? ids.slice(0, ids.length - 1) : ids;
                return { rowCount: returned.length, rows: returned.map((id) => ({ order_id: id })) };
              }
              return { rowCount: 0, rows: [] };
            },
            release() {},
          };
        },
      };
    }

    const pool1 = makeFakePool('shard_1');
    const pool2 = makeFakePool('shard_2');

    const repo = createOrderRepository({
      logger,
      shardRouter: {
        async resolveOrderTarget(customerId) {
          if (customerId === 'cust_1002') {
            return { pool: pool1, virtualShardId: 52, physicalShardId: 'shard_1' };
          }
          return { pool: pool2, virtualShardId: 7, physicalShardId: 'shard_2' };
        },
      },
    });

    const result = await repo.insertOrderBatch({
      importId: '00000000-0000-4000-8000-000000000010',
      batchNumber: 1,
      orders: [
        {
          order_id: 'ord-1',
          customer_id: 'cust_1002',
          order_date: '2026-12-01T10:00:00.000Z',
          order_amount: '149.99',
          status: 'COMPLETED',
        },
        {
          order_id: 'ord-2',
          customer_id: 'cust_1002',
          order_date: '2026-12-01T10:05:00.000Z',
          order_amount: '0.10',
          status: 'PENDING',
        },
        {
          order_id: 'ord-3',
          customer_id: 'cust_1001',
          order_date: '2026-12-01T10:10:00.000Z',
          order_amount: '9999999999.99',
          status: 'PAID',
        },
      ],
    });

    assert.equal(result.batchRows, 3);
    assert.equal(result.insertedRows, 2);
    assert.equal(result.duplicateRows, 1);

    const shard1Insert = executedQueries.find(
      (q) => q.shardName === 'shard_1' && q.sql.includes('INSERT INTO orders')
    );
    const shard2Insert = executedQueries.find(
      (q) => q.shardName === 'shard_2' && q.sql.includes('INSERT INTO orders')
    );

    assert.deepEqual(shard1Insert.params[3], ['149.99', '0.10']);
    assert.equal(typeof shard1Insert.params[3][0], 'string');
    assert.deepEqual(shard2Insert.params[3], ['9999999999.99']);

    assert.ok(executedQueries.some((q) => q.shardName === 'shard_1' && q.sql === 'COMMIT'));
    assert.ok(executedQueries.some((q) => q.shardName === 'shard_2' && q.sql === 'COMMIT'));
  });

  it('rolls back the shard transaction and rethrows on database insert failure', async () => {
    const sqlLog = [];
    let released = false;

    const failingPool = {
      async connect() {
        return {
          async query(sql) {
            sqlLog.push(sql.trim());
            if (sql.includes('INSERT INTO orders')) {
              throw new Error('simulated disk full on shard');
            }
            return { rowCount: 0, rows: [] };
          },
          release() {
            released = true;
          },
        };
      },
    };

    const releasedClaims = [];
    const repo = createOrderRepository({
      logger,
      shardRouter: {
        async resolveOrderTarget() {
          return { pool: failingPool, virtualShardId: 7, physicalShardId: 'shard_2' };
        },
      },
      orderRegistryRepository: {
        async claimOrders({ orders }) {
          return {
            claimToken: 'claim-tok-1',
            claimedOrderIds: orders.map((o) => o.order_id),
            committedDuplicates: [],
            activePendingDuplicates: [],
            reconcilablePending: [],
          };
        },
        async releasePendingClaims(params) {
          releasedClaims.push(params);
          return { deletedCount: params.orderIds.length };
        },
        async confirmCommittedOrders() {
          throw new Error('Should not confirm after rollback');
        },
      },
    });

    await assert.rejects(
      () =>
        repo.insertOrderBatch({
          importId: '00000000-0000-4000-8000-000000000011',
          batchNumber: 1,
          orders: [
            {
              order_id: 'ord-fail',
              customer_id: 'cust_1001',
              order_date: '2026-12-01T10:00:00.000Z',
              order_amount: '10.00',
              status: 'PAID',
            },
          ],
        }),
      /simulated disk full/
    );

    assert.equal(sqlLog[0], 'BEGIN');
    assert.equal(sqlLog[sqlLog.length - 1], 'ROLLBACK');
    assert.equal(released, true);
    assert.deepEqual(releasedClaims, [
      {
        orderIds: ['ord-fail'],
        importId: '00000000-0000-4000-8000-000000000011',
        claimToken: 'claim-tok-1',
      },
    ]);
  });
});
