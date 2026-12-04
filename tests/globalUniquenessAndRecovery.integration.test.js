const crypto = require('crypto');
const { Readable } = require('stream');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const {
  loadEnv,
  requireDatabaseConfig,
  requireDevAuthConfig,
} = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const { createApp } = require('../src/app');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');
const { runAllMigrations } = require('../src/infrastructure/postgres/migrator');
const { createUserRepository } = require('../src/modules/users/userRepository');
const {
  createShardRegistryRepository,
} = require('../src/modules/shards/shardRegistryRepository');
const { createShardRouter } = require('../src/modules/shards/shardRouter');
const { createImportRepository } = require('../src/modules/imports/importRepository');
const {
  createOrderRegistryRepository,
} = require('../src/modules/orders/orderRegistryRepository');
const { createOrderRepository } = require('../src/modules/orders/orderRepository');
const { createOrderImportService } = require('../src/modules/imports/orderImportService');
const { createDevAuthMiddleware } = require('../src/middlewares/devAuth');
const { buildObjectName } = require('../src/infrastructure/gcs/gcsAdapter');

function createMockGcs() {
  const objects = new Map();

  return {
    objects,
    async uploadStream({ importId, filename, contentType, stream, timestamp }) {
      const chunks = [];
      for await (const chunk of stream) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
      }
      const buffer = Buffer.concat(chunks);
      const bytes = buffer.length;
      const objectName = buildObjectName({ importId, filename, timestamp });
      objects.set(objectName, buffer);
      return {
        bucket: 'mock-orders-bucket',
        objectName,
        gcsUri: `gs://mock-orders-bucket/${objectName}`,
        originalFilename: filename,
        sanitizedFilename: filename,
        contentType,
        bytesUploaded: bytes,
        uploadedAt: new Date().toISOString(),
        generation: '1',
        metadata: {},
      };
    },
    createReadStream({ objectName }) {
      const buffer = objects.get(objectName);
      if (!buffer) {
        return new Readable({
          read() {
            this.destroy(new Error(`Mock GCS object not found: ${objectName}`));
          },
        });
      }
      return Readable.from(buffer);
    },
  };
}

function createMockImportQueue() {
  const jobs = [];
  return {
    jobs,
    async enqueueImportJob(payload) {
      jobs.push(payload);
      return { jobId: payload.importId, queueName: 'order-imports' };
    },
  };
}

describe('Global order_id Uniqueness & Partial-Commit Retry Safety (Live PostgreSQL)', () => {
  let config;
  let devAuthConfig;
  let manager;
  let shardRouter;
  let importRepository;
  let orderRegistryRepository;
  let devAuthMiddleware;
  const logger = createLogger({ level: 'silent' });
  const runTag = crypto.randomUUID().slice(0, 8);
  const createdImportIds = [];

  function buildTestApp({ batchSize = 500, customPoolGetter } = {}) {
    const getShardPoolById = customPoolGetter || ((id) => manager.getShardPool(id));
    const effectiveRouter = customPoolGetter
      ? {
          async resolveOrderTarget(customerId, options) {
            const target = await shardRouter.resolveOrderTarget(customerId, options);
            return {
              ...target,
              pool: getShardPoolById(target.physicalShardId),
            };
          },
        }
      : shardRouter;

    const orderRepository = createOrderRepository({
      shardRouter: effectiveRouter,
      orderRegistryRepository,
      getShardPoolById,
      logger,
    });

    const importQueue = createMockImportQueue();
    const orderImportService = createOrderImportService({
      gcsStorageAdapter: createMockGcs(),
      gcsBucketName: 'mock-orders-bucket',
      importRepository,
      orderRepository,
      importQueue,
      batchSize,
      errorBatchSize: 50,
      logger,
    });

    const app = createApp({
      config,
      logger,
      devAuthMiddleware,
      orderImportService,
    });
    app.orderImportService = orderImportService;
    app.importQueue = importQueue;
    return app;
  }

  before(async () => {
    config = loadEnv();
    const dbConfig = requireDatabaseConfig(config);
    devAuthConfig = requireDevAuthConfig(config);
    manager = createPostgresManager({ ...dbConfig, logger });
    await runAllMigrations(manager);

    const userRepo = createUserRepository(manager.getControlPool());
    await userRepo.seedDevAdminUser({
      id: devAuthConfig.userId,
      name: devAuthConfig.userName,
      email: devAuthConfig.userEmail,
    });

    const registryRepo = createShardRegistryRepository(manager.getControlPool());
    await registryRepo.seedInitialMappings({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      physicalShardIds: manager.getShardIds(),
    });

    shardRouter = createShardRouter({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      cacheTtlMs: config.SHARD_REGISTRY_CACHE_TTL_MS,
      registryRepository: registryRepo,
      postgresManager: manager,
      logger,
    });

    importRepository = createImportRepository(manager.getControlPool());
    orderRegistryRepository = createOrderRegistryRepository(manager.getControlPool());
    devAuthMiddleware = createDevAuthMiddleware({
      expectedToken: devAuthConfig.token,
      demoUserId: devAuthConfig.userId,
      userRepository: userRepo,
      nodeEnv: 'test',
    });
  });

  after(async () => {
    if (manager && createdImportIds.length > 0) {
      for (const [, pool] of manager.getAllShardPools()) {
        await pool.query('DELETE FROM orders WHERE import_id = ANY($1::uuid[])', [
          createdImportIds,
        ]);
      }
      await manager
        .getControlPool()
        .query('DELETE FROM imports WHERE id = ANY($1::uuid[])', [createdImportIds]);
    }
    if (manager) {
      await manager.closeAll();
    }
  });

  it('prevents duplicate order_ids within one batch, across batches, across imports, and across different shards/customers', async () => {
    // cust_1001 -> shard_2, cust_1002 -> shard_1
    const app = buildTestApp({ batchSize: 2 });

    const idSameBatch = `ord-${runTag}-samebatch`;
    const idCrossCustSameBatch = `ord-${runTag}-crosscust-batch`;
    const idCrossBatch = `ord-${runTag}-crossbatch`;
    const idCrossImport = `ord-${runTag}-crossimport`;

    // Upload 1: 6 valid rows, 3 of which are duplicates in different ways
    const csv1 = [
      'order_id,customer_id,order_date,order_amount,status',
      // Batch 1 (rows 1-2): same-batch same-customer duplicate
      `${idSameBatch},cust_1001,2026-12-01T10:00:00Z,10.00,PAID`,
      `${idSameBatch},cust_1001,2026-12-01T10:00:00Z,10.00,PAID`,
      // Batch 2 (rows 3-4): same-batch DIFFERENT customer (shard_2 vs shard_1)
      `${idCrossCustSameBatch},cust_1001,2026-12-01T10:05:00Z,20.00,PAID`,
      `${idCrossCustSameBatch},cust_1002,2026-12-01T10:05:00Z,20.00,PAID`,
      // Batch 3 (rows 5-6): first occurrence of idCrossBatch (shard_1) + idCrossImport (shard_2)
      `${idCrossBatch},cust_1002,2026-12-01T10:10:00Z,30.00,PAID`,
      `${idCrossImport},cust_1001,2026-12-01T10:15:00Z,40.00,PAID`,
      // Batch 4 (row 7): cross-batch DIFFERENT customer duplicate of idCrossBatch (would hit shard_2)
      `${idCrossBatch},cust_1001,2026-12-01T10:10:00Z,30.00,PAID`,
    ].join('\n');

    const res1 = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv1), { filename: 'dup-matrix-1.csv', contentType: 'text/csv' });

    assert.equal(res1.status, 202);
    createdImportIds.push(res1.body.importId);
    assert.equal(res1.body.status, 'QUEUED');

    const proc1 = await app.orderImportService.processQueuedImport({
      importId: res1.body.importId,
      attemptNumber: 1,
    });
    assert.equal(proc1.totalRows, 7);
    assert.equal(proc1.validRows, 7);
    assert.equal(proc1.insertedRows, 4);
    assert.equal(proc1.duplicateRows, 3);

    // Upload 2: cross-import duplicate targeting DIFFERENT customer_id (cust_1002 -> shard_1)
    const csv2 = [
      'order_id,customer_id,order_date,order_amount,status',
      `${idCrossImport},cust_1002,2026-12-01T10:15:00Z,40.00,PAID`,
    ].join('\n');

    const res2 = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv2), { filename: 'dup-matrix-2.csv', contentType: 'text/csv' });

    assert.equal(res2.status, 202);
    createdImportIds.push(res2.body.importId);
    assert.equal(res2.body.status, 'QUEUED');

    const proc2 = await app.orderImportService.processQueuedImport({
      importId: res2.body.importId,
      attemptNumber: 1,
    });
    assert.equal(proc2.insertedRows, 0);
    assert.equal(proc2.duplicateRows, 1);

    // Assert NO order_id exists on more than one shard across all physical shards
    const allIds = [idSameBatch, idCrossCustSameBatch, idCrossBatch, idCrossImport];
    const s1 = await manager
      .getShardPool('shard_1')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [allIds]);
    const s2 = await manager
      .getShardPool('shard_2')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [allIds]);

    assert.deepEqual(
      s1.rows.map((r) => r.order_id).sort(),
      [idCrossBatch]
    );
    assert.deepEqual(
      s2.rows.map((r) => r.order_id).sort(),
      [idCrossCustSameBatch, idCrossImport, idSameBatch].sort()
    );

    const reg = await manager
      .getControlPool()
      .query(
        'SELECT order_id, state FROM order_registry WHERE order_id = ANY($1::text[]) ORDER BY order_id',
        [allIds]
      );
    assert.equal(reg.rows.length, 4);
    assert.ok(reg.rows.every((r) => r.state === 'COMMITTED'));
  });

  it('recovers cleanly on retry when shard_1 commits and shard_2 fails mid-import', async () => {
    const s1OrderA = `ord-${runTag}-retry-s1-a`;
    const s1OrderB = `ord-${runTag}-retry-s1-b`;
    const s2OrderA = `ord-${runTag}-retry-s2-a`;
    const s2OrderB = `ord-${runTag}-retry-s2-b`;

    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${s1OrderA},cust_1002,2026-12-01T10:00:00Z,11.00,PAID`,
      `${s1OrderB},cust_1002,2026-12-01T10:01:00Z,12.00,PAID`,
      `${s2OrderA},cust_1001,2026-12-01T10:02:00Z,21.00,PAID`,
      `${s2OrderB},cust_1001,2026-12-01T10:03:00Z,22.00,PAID`,
      `bad-retry-row,cust_1001,not-a-date,22.00,PAID`,
    ].join('\n');

    // Attempt 1: shard_1 succeeds & commits; shard_2 fails inside its TX
    const failingShard2App = buildTestApp({
      batchSize: 10,
      customPoolGetter(physicalShardId) {
        const realPool = manager.getShardPool(physicalShardId);
        if (physicalShardId !== 'shard_2') {
          return realPool;
        }
        return {
          async connect() {
            const client = await realPool.connect();
            return {
              async query(sql, params) {
                if (typeof sql === 'string' && sql.includes('INSERT INTO orders')) {
                  throw new Error('simulated shard_2 outage');
                }
                return client.query(sql, params);
              },
              release() {
                client.release();
              },
            };
          },
          query: realPool.query.bind(realPool),
        };
      },
    });

    const failRes = await request(failingShard2App)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), { filename: `partial-${runTag}.csv`, contentType: 'text/csv' });

    assert.equal(failRes.status, 202);
    createdImportIds.push(failRes.body.importId);

    await assert.rejects(
      () =>
        failingShard2App.orderImportService.processQueuedImport({
          importId: failRes.body.importId,
          attemptNumber: 1,
          willRetry: false,
        }),
      /simulated shard_2 outage/
    );

    const imp1 = await importRepository.findImportById(failRes.body.importId);

    // Partial failure counters must reflect reality (not zeros)
    assert.equal(imp1.status, 'FAILED');
    assert.equal(imp1.total_rows, 5);
    assert.equal(imp1.valid_rows, 4);
    assert.equal(imp1.invalid_rows, 1);
    assert.equal(imp1.inserted_rows, 2);
    assert.equal(imp1.duplicate_rows, 0);

    // shard_1 has its 2 rows; shard_2 has 0 rows; order_registry has 0 PENDING claims left
    const s1AfterFail = await manager
      .getShardPool('shard_1')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [[s1OrderA, s1OrderB]]);
    const s2AfterFail = await manager
      .getShardPool('shard_2')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [[s2OrderA, s2OrderB]]);
    const pendingLeft = await manager
      .getControlPool()
      .query("SELECT order_id FROM order_registry WHERE import_id = $1 AND state = 'PENDING'", [
        imp1.id,
      ]);

    assert.equal(s1AfterFail.rowCount, 2);
    assert.equal(s2AfterFail.rowCount, 0);
    assert.equal(pendingLeft.rowCount, 0);

    // Attempt 2: Retry uploading the exact same CSV with healthy shard_2
    const healthyApp = buildTestApp({ batchSize: 10 });
    const retryRes = await request(healthyApp)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), { filename: `partial-${runTag}.csv`, contentType: 'text/csv' });

    assert.equal(retryRes.status, 202);
    createdImportIds.push(retryRes.body.importId);
    assert.equal(retryRes.body.status, 'QUEUED');

    const retryProc = await healthyApp.orderImportService.processQueuedImport({
      importId: retryRes.body.importId,
      attemptNumber: 1,
    });

    assert.equal(retryProc.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(retryProc.totalRows, 5);
    assert.equal(retryProc.validRows, 4);
    assert.equal(retryProc.invalidRows, 1);
    assert.equal(retryProc.insertedRows, 2); // missing shard_2 rows inserted
    assert.equal(retryProc.duplicateRows, 2); // shard_1 rows skipped idempotently

    const s1AfterRetry = await manager
      .getShardPool('shard_1')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [[s1OrderA, s1OrderB]]);
    const s2AfterRetry = await manager
      .getShardPool('shard_2')
      .query('SELECT order_id FROM orders WHERE order_id = ANY($1::text[])', [[s2OrderA, s2OrderB]]);

    assert.equal(s1AfterRetry.rowCount, 2);
    assert.equal(s2AfterRetry.rowCount, 2);
  });

  it('reconciles orphaned PENDING claims left by a simulated process crash after shard_1 commit', async () => {
    const crashedCommittedOrder = `ord-${runTag}-crash-committed`;
    const crashedUncommittedOrder = `ord-${runTag}-crash-uncommitted`;

    // Seed synthetic crashed import + orphaned PENDING claims directly
    const crashedImportId = crypto.randomUUID();
    createdImportIds.push(crashedImportId);
    await manager.getControlPool().query(
      `
        INSERT INTO imports (id, original_filename, gcs_bucket, gcs_object_name, status)
        VALUES ($1, 'crashed.csv', 'mock-bucket', 'imports/crashed.csv', 'FAILED')
      `,
      [crashedImportId]
    );

    // Case A: shard_1 DID commit, but process crashed before updating order_registry to COMMITTED
    await manager.getShardPool('shard_1').query(
      `
        INSERT INTO orders (order_id, customer_id, order_date, order_amount, status, virtual_shard_id, import_id)
        VALUES ($1, 'cust_1002', '2026-12-01T10:00:00Z', 55.00, 'PAID', 52, $2)
      `,
      [crashedCommittedOrder, crashedImportId]
    );
    await manager.getControlPool().query(
      `
        INSERT INTO order_registry (order_id, customer_id, virtual_shard_id, physical_shard_id, import_id, state)
        VALUES
          ($1, 'cust_1002', 52, 'shard_1', $3, 'PENDING'),
          ($2, 'cust_1001', 7, 'shard_2', $3, 'PENDING')
      `,
      [crashedCommittedOrder, crashedUncommittedOrder, crashedImportId]
    );

    // Retry upload with healthy app
    const app = buildTestApp({ batchSize: 10 });
    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${crashedCommittedOrder},cust_1002,2026-12-01T10:00:00Z,55.00,PAID`,
      `${crashedUncommittedOrder},cust_1001,2026-12-01T10:05:00Z,65.00,PAID`,
    ].join('\n');

    const res = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), { filename: 'crash-recovery.csv', contentType: 'text/csv' });

    assert.equal(res.status, 202);
    createdImportIds.push(res.body.importId);

    const proc = await app.orderImportService.processQueuedImport({
      importId: res.body.importId,
      attemptNumber: 1,
    });
    assert.equal(proc.insertedRows, 1); // crashedUncommittedOrder inserted
    assert.equal(proc.duplicateRows, 1); // crashedCommittedOrder reconciled as duplicate

    const regStates = await manager
      .getControlPool()
      .query(
        'SELECT order_id, state FROM order_registry WHERE order_id = ANY($1::text[]) ORDER BY order_id',
        [[crashedCommittedOrder, crashedUncommittedOrder]]
      );
    assert.deepEqual(regStates.rows, [
      { order_id: crashedCommittedOrder, state: 'COMMITTED' },
      { order_id: crashedUncommittedOrder, state: 'COMMITTED' },
    ]);
  });

  it('prevents two simultaneous imports from both inserting the same global order_id across shards', async () => {
    const sharedOrderId = `ord-${runTag}-concurrent-race`;

    // Delay shard writes slightly so both concurrent imports overlap in PROCESSING + PENDING window
    const racingApp = buildTestApp({
      batchSize: 10,
      customPoolGetter(physicalShardId) {
        const realPool = manager.getShardPool(physicalShardId);
        return {
          async connect() {
            const client = await realPool.connect();
            return {
              async query(sql, params) {
                if (typeof sql === 'string' && sql.includes('INSERT INTO orders')) {
                  await new Promise((resolve) => setTimeout(resolve, 60));
                }
                return client.query(sql, params);
              },
              release() {
                client.release();
              },
            };
          },
          query: realPool.query.bind(realPool),
        };
      },
    });

    const csvForShard2 = [
      'order_id,customer_id,order_date,order_amount,status',
      `${sharedOrderId},cust_1001,2026-12-01T10:00:00Z,99.00,PAID`,
    ].join('\n');

    const csvForShard1 = [
      'order_id,customer_id,order_date,order_amount,status',
      `${sharedOrderId},cust_1002,2026-12-01T10:00:00Z,99.00,PAID`,
    ].join('\n');

    const [resA, resB] = await Promise.all([
      request(racingApp)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from(csvForShard2), {
          filename: 'race-a.csv',
          contentType: 'text/csv',
        }),
      request(racingApp)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from(csvForShard1), {
          filename: 'race-b.csv',
          contentType: 'text/csv',
        }),
    ]);

    assert.equal(resA.status, 202);
    assert.equal(resB.status, 202);
    createdImportIds.push(resA.body.importId, resB.body.importId);

    const [procA, procB] = await Promise.all([
      racingApp.orderImportService.processQueuedImport({
        importId: resA.body.importId,
        attemptNumber: 1,
      }),
      racingApp.orderImportService.processQueuedImport({
        importId: resB.body.importId,
        attemptNumber: 1,
      }),
    ]);

    // Exactly one concurrent import inserted it and the other counted it as a duplicate
    assert.equal(procA.insertedRows + procB.insertedRows, 1);
    assert.equal(procA.duplicateRows + procB.duplicateRows, 1);

    const s1Count = await manager
      .getShardPool('shard_1')
      .query('SELECT COUNT(*)::int AS cnt FROM orders WHERE order_id = $1', [sharedOrderId]);
    const s2Count = await manager
      .getShardPool('shard_2')
      .query('SELECT COUNT(*)::int AS cnt FROM orders WHERE order_id = $1', [sharedOrderId]);

    assert.equal(s1Count.rows[0].cnt + s2Count.rows[0].cnt, 1);

    const regRow = await orderRegistryRepository.findByOrderId(sharedOrderId);
    assert.equal(regRow.state, 'COMMITTED');

    // Verify operation-scoped release cannot delete a claim owned by another import/claimToken
    const releaseAttempt = await orderRegistryRepository.releasePendingClaims({
      orderIds: [sharedOrderId],
      importId: crypto.randomUUID(),
      claimToken: crypto.randomUUID(),
    });
    assert.equal(releaseAttempt.deletedCount, 0);
  });
});
