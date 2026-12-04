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
      const objectName = buildObjectName({ importId, filename, timestamp });
      objects.set(objectName, buffer);
      return {
        bucket: 'mock-orders-bucket',
        objectName,
        gcsUri: `gs://mock-orders-bucket/${objectName}`,
        originalFilename: filename,
        sanitizedFilename: filename,
        contentType,
        bytesUploaded: buffer.length,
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
  return {
    async enqueueImportJob(payload) {
      return { jobId: payload.importId, queueName: 'order-imports' };
    },
  };
}

describe('Read APIs Integration (GET /orders/:orderId, GET /orders, GET /imports/:id)', () => {
  let config;
  let devAuthConfig;
  let manager;
  let importRepository;
  let orderRegistryRepository;
  let orderRepository;
  let orderImportService;
  let devAuthMiddleware;
  let app;
  const queriedShardIds = [];
  const logger = createLogger({ level: 'silent' });
  const runTag = crypto.randomUUID().slice(0, 8);
  const createdImportIds = [];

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

    const shardRouter = createShardRouter({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      cacheTtlMs: config.SHARD_REGISTRY_CACHE_TTL_MS,
      registryRepository: registryRepo,
      postgresManager: manager,
      logger,
    });

    importRepository = createImportRepository(manager.getControlPool());
    orderRegistryRepository = createOrderRegistryRepository(manager.getControlPool());
    orderRepository = createOrderRepository({
      shardRouter,
      orderRegistryRepository,
      getShardPoolById(physicalShardId) {
        queriedShardIds.push(physicalShardId);
        return manager.getShardPool(physicalShardId);
      },
      logger,
    });

    orderImportService = createOrderImportService({
      gcsStorageAdapter: createMockGcs(),
      gcsBucketName: 'mock-orders-bucket',
      importRepository,
      orderRepository,
      importQueue: createMockImportQueue(),
      batchSize: 100,
      errorBatchSize: 50,
      logger,
    });

    devAuthMiddleware = createDevAuthMiddleware({
      expectedToken: devAuthConfig.token,
      demoUserId: devAuthConfig.userId,
      userRepository: userRepo,
      nodeEnv: 'test',
    });

    app = createApp({
      config,
      logger,
      devAuthMiddleware,
      orderImportService,
      orderRepository,
      importRepository,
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

  it('requires authentication on all Read APIs', async () => {
    const r1 = await request(app).get('/orders/any-id');
    const r2 = await request(app).get('/orders?customerId=cust_1001');
    const r3 = await request(app).get(`/imports/${crypto.randomUUID()}`);

    assert.equal(r1.status, 401);
    assert.equal(r2.status, 401);
    assert.equal(r3.status, 401);
  });

  it('retrieves orders by orderId via order_registry without scanning all shards, and handles missing/PENDING states', async () => {
    const cust = `cust_read_${runTag}`;
    const ordA = `ord-${runTag}-a`;
    const ordB = `ord-${runTag}-b`;
    const ordC = `ord-${runTag}-c`;

    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${ordA},${cust},2026-12-01T10:00:00Z,10.50,PAID`,
      `${ordB},${cust},2026-12-02T10:00:00Z,20.00,SHIPPED`,
      `${ordC},${cust},2026-12-03T10:00:00Z,30.25,COMPLETED`,
      `bad-row,${cust},not-a-date,10.00,PAID`,
    ].join('\n');

    const uploadRes = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), { filename: 'read-api.csv', contentType: 'text/csv' });

    assert.equal(uploadRes.status, 202);
    assert.equal(uploadRes.body.status, 'QUEUED');
    createdImportIds.push(uploadRes.body.importId);

    // Check QUEUED state via GET /imports/:id before worker executes
    const queuedImportRes = await request(app)
      .get(`/imports/${uploadRes.body.importId}`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(queuedImportRes.status, 200);
    assert.equal(queuedImportRes.body.status, 'QUEUED');
    assert.equal(queuedImportRes.body.retryCount, 0);

    await orderImportService.processQueuedImport({
      importId: uploadRes.body.importId,
      attemptNumber: 1,
    });

    // 1. GET /orders/:orderId -> hits ONLY the single shard from order_registry
    queriedShardIds.length = 0;
    const orderRes = await request(app)
      .get(`/orders/${ordB}`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);

    assert.equal(orderRes.status, 200);
    assert.equal(queriedShardIds.length, 1);
    assert.equal(orderRes.body.order.orderId, ordB);
    assert.equal(orderRes.body.order.customerId, cust);
    assert.equal(orderRes.body.order.orderAmount, '20.00');
    assert.equal(orderRes.body.shard.registryState, 'COMMITTED');

    // 2. Unknown order -> 404 ORDER_NOT_FOUND
    const missingOrder = await request(app)
      .get('/orders/does-not-exist-order-999')
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(missingOrder.status, 404);
    assert.equal(missingOrder.body.error.code, 'ORDER_NOT_FOUND');

    // 3. PENDING registry state with no committed shard row -> 404 ORDER_PENDING
    const pendingImportId = crypto.randomUUID();
    const pendingOrderId = `ord-${runTag}-pending-only`;
    createdImportIds.push(pendingImportId);
    await manager.getControlPool().query(
      `
        INSERT INTO imports (id, original_filename, gcs_bucket, gcs_object_name, status)
        VALUES ($1, 'in-flight.csv', 'mock-bucket', 'imports/in-flight.csv', 'PROCESSING')
      `,
      [pendingImportId]
    );
    await manager.getControlPool().query(
      `
        INSERT INTO order_registry (order_id, customer_id, virtual_shard_id, physical_shard_id, import_id, claim_token, state)
        VALUES ($1, $2, 7, 'shard_2', $3, $4, 'PENDING')
      `,
      [pendingOrderId, cust, pendingImportId, crypto.randomUUID()]
    );

    queriedShardIds.length = 0;
    const pendingRes = await request(app)
      .get(`/orders/${pendingOrderId}`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(pendingRes.status, 404);
    assert.equal(pendingRes.body.error.code, 'ORDER_PENDING');
    assert.deepEqual(queriedShardIds, ['shard_2']);

    // 4. GET /orders?customerId= paginated and ordered by order_date DESC, order_id ASC
    const page1 = await request(app)
      .get(`/orders?customerId=${encodeURIComponent(cust)}&limit=2&offset=0`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(page1.status, 200);
    assert.equal(page1.body.customerId, cust);
    assert.deepEqual(page1.body.pagination, { limit: 2, offset: 0, total: 3, hasMore: true });
    assert.deepEqual(
      page1.body.orders.map((o) => o.orderId),
      [ordC, ordB]
    );

    const page2 = await request(app)
      .get(`/orders?customerId=${encodeURIComponent(cust)}&limit=2&offset=2`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(page2.status, 200);
    assert.deepEqual(page2.body.pagination, { limit: 2, offset: 2, total: 3, hasMore: false });
    assert.deepEqual(
      page2.body.orders.map((o) => o.orderId),
      [ordA]
    );

    // Invalid query params -> 400
    const badQuery = await request(app)
      .get('/orders?limit=500')
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(badQuery.status, 400);
    assert.equal(badQuery.body.error.code, 'INVALID_QUERY');

    // 5. GET /imports/:id
    const importRes = await request(app)
      .get(`/imports/${uploadRes.body.importId}`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(importRes.status, 200);
    assert.equal(importRes.body.importId, uploadRes.body.importId);
    assert.equal(importRes.body.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(importRes.body.retryCount, 0);
    assert.equal(importRes.body.originalFilename, 'read-api.csv');
    assert.equal(importRes.body.totalRows, 4);
    assert.equal(importRes.body.validRows, 3);
    assert.equal(importRes.body.invalidRows, 1);
    assert.equal(importRes.body.insertedRows, 3);
    assert.equal(importRes.body.duplicateRows, 0);
    assert.ok(importRes.body.gcsObjectPath);
    assert.equal(importRes.body.uploaded_by_user_id, undefined);

    const badImportId = await request(app)
      .get('/imports/not-a-uuid')
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(badImportId.status, 400);

    const missingImport = await request(app)
      .get(`/imports/${crypto.randomUUID()}`)
      .set('Authorization', `Bearer ${devAuthConfig.token}`);
    assert.equal(missingImport.status, 404);
  });
});
