const crypto = require('crypto');
const { Readable } = require('stream');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const { Queue } = require('bullmq');
const {
  loadEnv,
  requireDatabaseConfig,
  requireDevAuthConfig,
  requireQueueConfig,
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
const {
  createRedisConnection,
  closeRedisConnection,
} = require('../src/infrastructure/queue/redisConnection');
const {
  IMPORT_JOB_NAME,
  createImportQueue,
} = require('../src/infrastructure/queue/importQueue');
const { createImportWorker } = require('../src/workers/importWorker');

function createStatefulMockGcs({ readStreamFactory } = {}) {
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
      if (readStreamFactory) {
        const customStream = readStreamFactory({ objectName, objects });
        if (customStream) {
          return customStream;
        }
      }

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

async function pollImportUntilDone(app, token, importId, { timeoutMs = 20000, intervalMs = 50 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await request(app)
      .get(`/imports/${importId}`)
      .set('Authorization', `Bearer ${token}`);
    assert.equal(res.status, 200);

    if (
      res.body.status === 'COMPLETED' ||
      res.body.status === 'COMPLETED_WITH_ERRORS' ||
      res.body.status === 'FAILED' ||
      res.body.status === 'UPLOAD_FAILED'
    ) {
      return res.body;
    }

    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`Timed out waiting for import ${importId} to finish`);
}

describe('Async BullMQ + Redis + PostgreSQL + Worker End-to-End Integration', () => {
  let config;
  let dbConfig;
  let devAuthConfig;
  let queueConfig;
  let manager;
  let shardRouter;
  let importRepository;
  let orderRegistryRepository;
  let devAuthMiddleware;
  let apiRedis;
  let workerRedis;
  const logger = createLogger({ level: 'silent' });
  const runTag = crypto.randomUUID().slice(0, 8);
  const queueName = `test-order-imports-${runTag}`;
  const createdImportIds = [];
  const activeWorkers = [];
  const activeQueues = [];

  before(async () => {
    config = loadEnv();
    dbConfig = requireDatabaseConfig(config);
    devAuthConfig = requireDevAuthConfig(config);
    queueConfig = requireQueueConfig(config);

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

    apiRedis = createRedisConnection({ redisUrl: queueConfig.redisUrl, logger });
    workerRedis = createRedisConnection({ redisUrl: queueConfig.redisUrl, logger });
  });

  after(async () => {
    for (const worker of activeWorkers) {
      await worker.close();
    }
    for (const q of activeQueues) {
      await q.close();
    }
    if (apiRedis) {
      const rawQueue = new Queue(queueName, { connection: apiRedis });
      try {
        await rawQueue.obliterate({ force: true });
      } finally {
        await rawQueue.close();
      }
      await closeRedisConnection(apiRedis);
    }
    if (workerRedis) {
      await closeRedisConnection(workerRedis);
    }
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

  function createStack({
    gcsAdapter = createStatefulMockGcs(),
    orderRepositoryOverride = null,
    jobAttempts = 3,
    jobBackoffMs = 150,
    concurrency = 2,
    batchSize = 250,
  } = {}) {
    const orderRepository =
      orderRepositoryOverride ||
      createOrderRepository({
        shardRouter,
        orderRegistryRepository,
        getShardPoolById: (id) => manager.getShardPool(id),
        logger,
      });

    const importQueue = createImportQueue({
      queueName,
      connection: apiRedis,
      jobAttempts,
      jobBackoffMs,
      logger,
    });
    activeQueues.push(importQueue);

    const orderImportService = createOrderImportService({
      gcsStorageAdapter: gcsAdapter,
      gcsBucketName: 'mock-orders-bucket',
      importRepository,
      orderRepository,
      importQueue,
      batchSize,
      errorBatchSize: 100,
      maxSampleErrors: 25,
      logger,
    });

    const app = createApp({
      config,
      logger,
      devAuthMiddleware,
      orderImportService,
      orderRepository,
      importRepository,
    });

    const worker = createImportWorker({
      queueName,
      connection: workerRedis,
      concurrency,
      orderImportService,
      logger,
    });
    activeWorkers.push(worker);

    return { app, worker, importQueue, orderImportService, gcsAdapter };
  }

  it('returns 202 on upload, queues a real BullMQ job in Redis, and finishes via worker', async () => {
    const { app, worker, gcsAdapter } = createStack();
    await worker.waitUntilReady();

    try {
      const ord1 = `ord-${runTag}-e2e-1`;
      const ord2 = `ord-${runTag}-e2e-2`;
      const csv = [
        'order_id,customer_id,order_date,order_amount,status',
        `${ord1},cust_1001,2026-12-01T10:00:00Z,101.25,PAID`,
        `${ord2},cust_1002,2026-12-01T11:00:00Z,202.50,SHIPPED`,
        `bad-${runTag},cust_1001,invalid-date,10.00,PAID`,
      ].join('\n');

      const uploadRes = await request(app)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from(csv), {
          filename: 'async-e2e.csv',
          contentType: 'text/csv',
        });

      assert.equal(uploadRes.status, 202);
      assert.equal(uploadRes.body.status, 'QUEUED');
      assert.equal(uploadRes.body.jobId, uploadRes.body.importId);
      assert.ok(gcsAdapter.objects.has(uploadRes.body.gcsObjectPath));
      createdImportIds.push(uploadRes.body.importId);

      const completed = await pollImportUntilDone(
        app,
        devAuthConfig.token,
        uploadRes.body.importId
      );

      assert.equal(completed.status, 'COMPLETED_WITH_ERRORS');
      assert.equal(completed.totalRows, 3);
      assert.equal(completed.validRows, 2);
      assert.equal(completed.invalidRows, 1);
      assert.equal(completed.insertedRows, 2);
      assert.equal(completed.duplicateRows, 0);
      assert.equal(completed.retryCount, 0);

      const getOrder = await request(app)
        .get(`/orders/${ord1}`)
        .set('Authorization', `Bearer ${devAuthConfig.token}`);
      assert.equal(getOrder.status, 200);
      assert.equal(getOrder.body.order.orderAmount, '101.25');
      assert.equal(getOrder.body.shard.registryState, 'COMMITTED');
    } finally {
      await worker.close();
    }
  });

  it('retries transient worker failures with exponential backoff and increments retryCount before succeeding', async () => {
    const baseOrderRepo = createOrderRepository({
      shardRouter,
      orderRegistryRepository,
      getShardPoolById: (id) => manager.getShardPool(id),
      logger,
    });

    let attemptsObserved = 0;
    const transientOrderRepo = {
      async insertOrderBatch(params) {
        attemptsObserved += 1;
        if (attemptsObserved === 1) {
          const transientErr = new Error('transient connection reset during batch insert');
          transientErr.code = 'ECONNRESET';
          throw transientErr;
        }
        return baseOrderRepo.insertOrderBatch(params);
      },
    };

    const { app, worker } = createStack({
      orderRepositoryOverride: transientOrderRepo,
      jobAttempts: 3,
      jobBackoffMs: 120,
    });
    await worker.waitUntilReady();

    try {
      const ord = `ord-${runTag}-retry-ok`;
      const csv = [
        'order_id,customer_id,order_date,order_amount,status',
        `${ord},cust_1001,2026-12-01T10:00:00Z,55.00,PAID`,
      ].join('\n');

      const uploadRes = await request(app)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from(csv), {
          filename: 'transient-retry.csv',
          contentType: 'text/csv',
        });

      assert.equal(uploadRes.status, 202);
      createdImportIds.push(uploadRes.body.importId);

      const completed = await pollImportUntilDone(
        app,
        devAuthConfig.token,
        uploadRes.body.importId
      );

      assert.equal(attemptsObserved, 2);
      assert.equal(completed.status, 'COMPLETED');
      assert.equal(completed.retryCount, 1);
      assert.equal(completed.insertedRows, 1);
    } finally {
      await worker.close();
    }
  });

  it('does not retry permanent errors such as MISSING_CSV_HEADERS or GCS 403 ACCESS_DENIED', async () => {
    let gcs403Reads = 0;
    const gcsAdapter = createStatefulMockGcs({
      readStreamFactory({ objectName, objects }) {
        if (objectName.includes('forbidden-403.csv')) {
          gcs403Reads += 1;
          return new Readable({
            read() {
              const err = new Error('Anonymous caller does not have storage.objects.get access');
              err.code = 403;
              this.destroy(err);
            },
          });
        }
        const buf = objects.get(objectName);
        return Readable.from(buf);
      },
    });

    const { app, worker } = createStack({
      gcsAdapter,
      jobAttempts: 4,
      jobBackoffMs: 100,
    });
    await worker.waitUntilReady();

    try {
      // 1. Permanent CSV header error
      const badHeaderRes = await request(app)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from('foo,bar\n1,2\n'), {
          filename: 'bad-headers.csv',
          contentType: 'text/csv',
        });
      assert.equal(badHeaderRes.status, 202);
      createdImportIds.push(badHeaderRes.body.importId);

      const badHeaderResult = await pollImportUntilDone(
        app,
        devAuthConfig.token,
        badHeaderRes.body.importId
      );
      assert.equal(badHeaderResult.status, 'FAILED');
      assert.equal(badHeaderResult.retryCount, 0);
      assert.match(badHeaderResult.errorSummary, /Missing required CSV header/i);

      // 2. Permanent 403 GCS_ACCESS_DENIED on worker read
      const forbiddenRes = await request(app)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach(
          'file',
          Buffer.from('order_id,customer_id,order_date,order_amount,status\no1,c1,2026-12-01T10:00:00Z,10.00,PAID\n'),
          {
            filename: 'forbidden-403.csv',
            contentType: 'text/csv',
          }
        );
      assert.equal(forbiddenRes.status, 202);
      createdImportIds.push(forbiddenRes.body.importId);

      const forbiddenResult = await pollImportUntilDone(
        app,
        devAuthConfig.token,
        forbiddenRes.body.importId
      );
      assert.equal(forbiddenResult.status, 'FAILED');
      assert.equal(forbiddenResult.retryCount, 0);
      assert.equal(gcs403Reads, 1);
      assert.match(forbiddenResult.errorSummary, /403|storage\.objects\.get|denied/i);
    } finally {
      await worker.close();
    }
  });

  it('safely skips duplicate BullMQ job delivery and recovers stale same-import PENDING claims after simulated worker crash', async () => {
    const baseOrderRepo = createOrderRepository({
      shardRouter,
      orderRegistryRepository,
      getShardPoolById: (id) => manager.getShardPool(id),
      logger,
    });

    const gcsAdapter = createStatefulMockGcs();
    const importQueue = createImportQueue({
      queueName,
      connection: apiRedis,
      jobAttempts: 3,
      jobBackoffMs: 100,
      logger,
    });
    activeQueues.push(importQueue);

    const orderImportService = createOrderImportService({
      gcsStorageAdapter: gcsAdapter,
      gcsBucketName: 'mock-orders-bucket',
      importRepository,
      orderRepository: baseOrderRepo,
      importQueue,
      batchSize: 100,
      errorBatchSize: 100,
      logger,
    });

    const app = createApp({
      config,
      logger,
      devAuthMiddleware,
      orderImportService,
      orderRepository: baseOrderRepo,
      importRepository,
    });

    const worker = createImportWorker({
      queueName,
      connection: workerRedis,
      concurrency: 1,
      orderImportService,
      logger,
    });
    activeWorkers.push(worker);
    await worker.waitUntilReady();

    try {
      // Simulate a worker crash mid-import: shard_1 order persisted, order_registry left PENDING
      // with expired claim owned by the SAME importId, while shard_2 order has not been written yet.
      const crashedImportId = crypto.randomUUID();
      createdImportIds.push(crashedImportId);
      const ordS1 = `ord-${runTag}-crash-s1`;
      const ordS2 = `ord-${runTag}-crash-s2`;

      const csv = [
        'order_id,customer_id,order_date,order_amount,status',
        `${ordS1},cust_1002,2026-12-01T10:00:00Z,33.00,PAID`,
        `${ordS2},cust_1001,2026-12-01T11:00:00Z,44.00,PAID`,
      ].join('\n');

      const gcsRes = await gcsAdapter.uploadStream({
        importId: crashedImportId,
        filename: 'crash-same-import.csv',
        contentType: 'text/csv',
        stream: Readable.from(Buffer.from(csv, 'utf8')),
      });

      await importRepository.createImport({
        id: crashedImportId,
        originalFilename: 'crash-same-import.csv',
        contentType: 'text/csv',
        gcsBucket: 'mock-orders-bucket',
        gcsObjectName: gcsRes.objectName,
        status: 'PROCESSING',
      });
      await manager.getControlPool().query(
        "UPDATE imports SET status = 'PROCESSING', updated_at = NOW() - INTERVAL '15 minutes' WHERE id = $1",
        [crashedImportId]
      );

      // Shard 1 already committed before crash, registry claim left stale PENDING
      await manager.getShardPool('shard_1').query(
        `
          INSERT INTO orders (order_id, customer_id, order_date, order_amount, status, virtual_shard_id, import_id)
          VALUES ($1, 'cust_1002', '2026-12-01T10:00:00Z', 33.00, 'PAID', 52, $2)
        `,
        [ordS1, crashedImportId]
      );
      await manager.getControlPool().query(
        `
          INSERT INTO order_registry (order_id, customer_id, virtual_shard_id, physical_shard_id, import_id, claim_token, state, created_at, updated_at)
          VALUES
            ($1, 'cust_1002', 52, 'shard_1', $3, $4, 'PENDING', NOW() - INTERVAL '15 minutes', NOW() - INTERVAL '15 minutes'),
            ($2, 'cust_1001', 7, 'shard_2', $3, $4, 'PENDING', NOW() - INTERVAL '15 minutes', NOW() - INTERVAL '15 minutes')
        `,
        [ordS1, ordS2, crashedImportId, crypto.randomUUID()]
      );

      // Re-enqueue crashed import via BullMQ
      const rawQueue = new Queue(queueName, { connection: apiRedis });
      activeQueues.push(rawQueue);
      await rawQueue.add(
        IMPORT_JOB_NAME,
        { importId: crashedImportId },
        { jobId: `${crashedImportId}-recover` }
      );

      const recovered = await pollImportUntilDone(app, devAuthConfig.token, crashedImportId);
      assert.equal(recovered.status, 'COMPLETED');
      assert.equal(recovered.insertedRows, 1); // ordS2 inserted
      assert.equal(recovered.duplicateRows, 1); // ordS1 reconciled on shard_1

      // Duplicate job delivery on already-completed import must be a safe no-op
      const dupResult = await orderImportService.processQueuedImport({
        importId: crashedImportId,
        attemptNumber: 2,
      });
      assert.equal(dupResult.skippedAlreadyCompleted, true);
      assert.equal(dupResult.status, 'COMPLETED');
    } finally {
      await worker.close();
    }
  });

  it('processes a 10,000-row CSV asynchronously end-to-end across HTTP 202, Redis/BullMQ, worker, and PostgreSQL shards', async () => {
    const { app, worker } = createStack({ batchSize: 500, concurrency: 2 });
    await worker.waitUntilReady();

    try {
      const lines = ['order_id,customer_id,order_date,order_amount,status'];
      const firstId = `ord-${runTag}-10k-00001`;
      const secondId = `ord-${runTag}-10k-00002`;

      for (let i = 1; i <= 9985; i += 1) {
        const orderId = `ord-${runTag}-10k-${String(i).padStart(5, '0')}`;
        const customerId = i % 2 === 0 ? 'cust_1001' : `cust_${1002 + (i % 300)}`;
        const amount = `${(i % 500) + 10}.${String(i % 100).padStart(2, '0')}`;
        lines.push(`${orderId},${customerId},2026-12-01T10:15:00Z,${amount},PAID`);
      }
      for (let j = 1; j <= 10; j += 1) {
        lines.push(`ord-${runTag}-10k-bad-${j},cust_1001,invalid-date,10.00,PAID`);
      }
      for (let k = 1; k <= 5; k += 1) {
        const targetId = k <= 2 ? secondId : firstId;
        const targetCustomer = k <= 2 ? 'cust_1002' : 'cust_1003';
        lines.push(`${targetId},${targetCustomer},2026-12-01T10:15:00Z,15.00,PAID`);
      }

      const uploadRes = await request(app)
        .post('/upload-orders')
        .set('Authorization', `Bearer ${devAuthConfig.token}`)
        .attach('file', Buffer.from(lines.join('\n'), 'utf8'), {
          filename: 'async-10k.csv',
          contentType: 'text/csv',
        });

      assert.equal(uploadRes.status, 202);
      assert.equal(uploadRes.body.status, 'QUEUED');
      createdImportIds.push(uploadRes.body.importId);

      const finalImport = await pollImportUntilDone(
        app,
        devAuthConfig.token,
        uploadRes.body.importId,
        { timeoutMs: 30000, intervalMs: 100 }
      );

      assert.equal(finalImport.status, 'COMPLETED_WITH_ERRORS');
      assert.equal(finalImport.totalRows, 10000);
      assert.equal(finalImport.validRows, 9990);
      assert.equal(finalImport.invalidRows, 10);
      assert.equal(finalImport.insertedRows, 9985);
      assert.equal(finalImport.duplicateRows, 5);

      const s1 = await manager
        .getShardPool('shard_1')
        .query('SELECT COUNT(*)::int AS cnt FROM orders WHERE import_id = $1', [
          uploadRes.body.importId,
        ]);
      const s2 = await manager
        .getShardPool('shard_2')
        .query('SELECT COUNT(*)::int AS cnt FROM orders WHERE import_id = $1', [
          uploadRes.body.importId,
        ]);
      assert.equal(s1.rows[0].cnt + s2.rows[0].cnt, 9985);
      assert.ok(s1.rows[0].cnt > 0);
      assert.ok(s2.rows[0].cnt > 0);
    } finally {
      await worker.close();
    }
  });
});
