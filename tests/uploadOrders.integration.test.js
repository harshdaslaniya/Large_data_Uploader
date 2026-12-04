const crypto = require('crypto');
const http = require('http');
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
const { createOrderRegistryRepository } = require('../src/modules/orders/orderRegistryRepository');
const { createOrderRepository } = require('../src/modules/orders/orderRepository');
const { createOrderImportService } = require('../src/modules/imports/orderImportService');
const { createDevAuthMiddleware } = require('../src/middlewares/devAuth');
const { buildObjectName } = require('../src/infrastructure/gcs/gcsAdapter');
const { AppError } = require('../src/middlewares/errorHandler');

function createMockGcsAdapter({ onUpload, failAfterChunks = null } = {}) {
  const objects = new Map();

  return {
    objects,
    async uploadStream({ importId, filename, contentType, stream, timestamp }) {
      const objectName = buildObjectName({ importId, filename, timestamp });
      const chunks = [];
      let chunkCount = 0;

      try {
        for await (const chunk of stream) {
          chunkCount += 1;
          if (failAfterChunks !== null && chunkCount >= failAfterChunks) {
            throw new AppError('GCS upload failed: simulated network reset', {
              statusCode: 502,
              code: 'GCS_UPLOAD_FAILED',
            });
          }
          chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
        }
      } catch (err) {
        if (!stream.destroyed) {
          stream.destroy(err);
        }
        throw err;
      }

      const buffer = Buffer.concat(chunks);
      objects.set(objectName, buffer);
      if (onUpload) {
        onUpload({ importId, objectName, contentType, buffer });
      }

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
            this.destroy(
              new AppError(`GCS object not found: ${objectName}`, {
                statusCode: 404,
                code: 'GCS_OBJECT_NOT_FOUND',
              })
            );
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

describe('POST /upload-orders End-to-End Integration (Live PostgreSQL + Mocked GCS)', () => {
  let config;
  let devAuthConfig;
  let manager;
  let importRepository;
  let orderRegistryRepository;
  let shardRouter;
  let userRepository;
  let devAuthMiddleware;
  const logger = createLogger({ level: 'silent' });
  const testRunTag = crypto.randomUUID().slice(0, 8);
  const createdImportIds = [];

  function buildAppWithGcs(mockGcs, overrides = {}) {
    const orderRepository =
      overrides.orderRepository ||
      createOrderRepository({
        shardRouter,
        orderRegistryRepository,
        getShardPoolById: (id) => manager.getShardPool(id),
        logger,
      });
    const activeImportRepo = overrides.importRepository || importRepository;
    const importQueue = overrides.importQueue || createMockImportQueue();
    const orderImportService = createOrderImportService({
      gcsStorageAdapter: mockGcs,
      gcsBucketName: 'mock-orders-bucket',
      importRepository: activeImportRepo,
      orderRepository,
      importQueue,
      batchSize: overrides.batchSize ?? 2,
      errorBatchSize: overrides.errorBatchSize ?? 2,
      maxSampleErrors: overrides.maxSampleErrors ?? 10,
      logger,
    });

    const app = createApp({
      config: overrides.config || config,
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

    userRepository = createUserRepository(manager.getControlPool());
    await userRepository.seedDevAdminUser({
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
      userRepository,
      nodeEnv: 'test',
    });
  });

  after(async () => {
    if (manager && createdImportIds.length > 0) {
      for (const [, shardPool] of manager.getAllShardPools()) {
        await shardPool.query('DELETE FROM orders WHERE import_id = ANY($1::uuid[])', [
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

  it('rejects unauthenticated requests with 401 and validates multipart requests cleanly', async () => {
    const app = buildAppWithGcs(createMockGcsAdapter());

    const unauth = await request(app).post('/upload-orders');
    assert.equal(unauth.status, 401);

    const wrongContentType = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .send({ notMultipart: true });
    assert.equal(wrongContentType.status, 400);
    assert.equal(wrongContentType.body.error.code, 'INVALID_CONTENT_TYPE');

    const missingFile = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .field('note', 'no file here');
    assert.equal(missingFile.status, 400);
    assert.equal(missingFile.body.error.code, 'MISSING_FILE');

    const wrongField = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('orders', Buffer.from('a,b\n1,2\n'), {
        filename: 'orders.csv',
        contentType: 'text/csv',
      });
    assert.equal(wrongField.status, 400);
    assert.equal(wrongField.body.error.code, 'INVALID_UPLOAD_FIELD');

    const unsupportedFile = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from('{"a":1}'), {
        filename: 'orders.json',
        contentType: 'application/json',
      });
    assert.equal(unsupportedFile.status, 415);
    assert.equal(unsupportedFile.body.error.code, 'UNSUPPORTED_FILE_TYPE');
  });

  it('enforces MAX_UPLOAD_BYTES and fails oversized streaming uploads with 413', async () => {
    const smallLimitConfig = { ...config, MAX_UPLOAD_BYTES: 1024 };
    const app = buildAppWithGcs(createMockGcsAdapter(), { config: smallLimitConfig });

    const oversizedCsv =
      'order_id,customer_id,order_date,order_amount,status\n' +
      'ord,cust_1001,2026-12-01T10:00:00Z,10.00,PAID\n'.repeat(100);

    const res = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(oversizedCsv), {
        filename: 'too-big.csv',
        contentType: 'text/csv',
      });

    assert.equal(res.status, 413);
    assert.equal(res.body.error.code, 'FILE_TOO_LARGE');

    const latestImport = await manager
      .getControlPool()
      .query(
        "SELECT id, status FROM imports WHERE original_filename = 'too-big.csv' ORDER BY created_at DESC LIMIT 1"
      );
    if (latestImport.rows[0]) {
      createdImportIds.push(latestImport.rows[0].id);
      assert.equal(latestImport.rows[0].status, 'UPLOAD_FAILED');
    }
  });

  it('uploads CSV to mocked GCS, routes valid rows across both shards, persists import_errors, and tracks duplicates', async () => {
    const uploadedBlobs = [];
    const app = buildAppWithGcs(
      createMockGcsAdapter({
        onUpload: (blob) => uploadedBlobs.push(blob),
      })
    );

    // cust_1001 -> shard_2 (orders_shard_2); cust_1002 -> shard_1 (orders_shard_1)
    const ord1 = `ord-${testRunTag}-1`;
    const ord2 = `ord-${testRunTag}-2`;
    const ord3 = `ord-${testRunTag}-3`;
    const csv = [
      'order_id,customer_id,order_date,order_amout,status',
      `${ord1},cust_1001,2026-12-01T10:00:00Z,149.99,COMPLETED`,
      `${ord2},cust_1002,2026-12-01T11:00:00Z,9999999999.99,PAID`,
      `bad-row-date,cust_1001,2026-02-30T10:00:00Z,15.00,PENDING`,
      `${ord3},cust_1001,2026-12-01T12:00:00Z,25.5,PROCESSING`,
      `bad-row-amt,cust_1002,2026-12-01T13:00:00Z,-4.00,PAID`,
    ].join('\n');

    const firstRes = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), {
        filename: 'mixed-orders.csv',
        contentType: 'text/csv',
      });

    assert.equal(firstRes.status, 202);
    createdImportIds.push(firstRes.body.importId);
    assert.equal(firstRes.body.status, 'QUEUED');
    assert.match(firstRes.body.gcsObjectPath, /^imports\/.+\-mixed-orders\.csv$/);
    assert.equal(uploadedBlobs[0].buffer.toString('utf8'), csv);
    assert.equal(app.importQueue.jobs.length, 1);
    assert.equal(app.importQueue.jobs[0].importId, firstRes.body.importId);

    const firstProcessed = await app.orderImportService.processQueuedImport({
      importId: firstRes.body.importId,
      attemptNumber: 1,
    });
    assert.equal(firstProcessed.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(firstProcessed.totalRows, 5);
    assert.equal(firstProcessed.validRows, 3);
    assert.equal(firstProcessed.invalidRows, 2);
    assert.equal(firstProcessed.insertedRows, 3);
    assert.equal(firstProcessed.duplicateRows, 0);

    // Verify shard placement and exact decimal string persistence
    const shard2Res = await manager
      .getShardPool('shard_2')
      .query(
        'SELECT order_id, order_amount::text AS amt, virtual_shard_id FROM orders WHERE order_id = ANY($1::text[]) ORDER BY order_id',
        [[ord1, ord3]]
      );
    assert.deepEqual(shard2Res.rows, [
      { order_id: ord1, amt: '149.99', virtual_shard_id: 7 },
      { order_id: ord3, amt: '25.50', virtual_shard_id: 7 },
    ]);

    const shard1Res = await manager
      .getShardPool('shard_1')
      .query(
        'SELECT order_id, order_amount::text AS amt, virtual_shard_id FROM orders WHERE order_id = $1',
        [ord2]
      );
    assert.deepEqual(shard1Res.rows, [
      { order_id: ord2, amt: '9999999999.99', virtual_shard_id: 52 },
    ]);

    // Verify control DB import record and import_errors rows
    const importRow = await importRepository.findImportById(firstRes.body.importId);
    assert.equal(importRow.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(importRow.uploaded_by_user_id, devAuthConfig.userId);
    assert.ok(importRow.completed_at);

    const errRows = await manager
      .getControlPool()
      .query(
        'SELECT row_number, error_code, raw_order_id FROM import_errors WHERE import_id = $1 ORDER BY row_number',
        [firstRes.body.importId]
      );
    assert.deepEqual(errRows.rows, [
      { row_number: 3, error_code: 'INVALID_ORDER_DATE', raw_order_id: 'bad-row-date' },
      { row_number: 5, error_code: 'INVALID_ORDER_AMOUNT', raw_order_id: 'bad-row-amt' },
    ]);

    // Re-upload the same valid orders -> idempotent duplicate skip
    const dupCsv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${ord1},cust_1001,2026-12-01T10:00:00Z,149.99,COMPLETED`,
      `${ord2},cust_1002,2026-12-01T11:00:00Z,9999999999.99,PAID`,
    ].join('\n');

    const dupRes = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(dupCsv), {
        filename: 'replay.csv',
        contentType: 'text/csv',
      });

    assert.equal(dupRes.status, 202);
    createdImportIds.push(dupRes.body.importId);
    assert.equal(dupRes.body.status, 'QUEUED');

    const dupProcessed = await app.orderImportService.processQueuedImport({
      importId: dupRes.body.importId,
      attemptNumber: 1,
    });
    assert.equal(dupProcessed.status, 'COMPLETED');
    assert.equal(dupProcessed.insertedRows, 0);
    assert.equal(dupProcessed.duplicateRows, 2);
  });

  it('tracks QUEUED -> PROCESSING -> COMPLETED lifecycle only after all persistence finishes', async () => {
    const seenStatusesDuringInsert = [];
    const baseOrderRepo = createOrderRepository({
      shardRouter,
      orderRegistryRepository,
      getShardPoolById: (id) => manager.getShardPool(id),
      logger,
    });
    const trackingOrderRepo = {
      async insertOrderBatch(params) {
        const currentImport = await importRepository.findImportById(params.importId);
        seenStatusesDuringInsert.push({
          status: currentImport.status,
          completedAt: currentImport.completed_at,
        });
        return baseOrderRepo.insertOrderBatch(params);
      },
    };

    const app = buildAppWithGcs(createMockGcsAdapter(), { orderRepository: trackingOrderRepo });
    const ord = `ord-${testRunTag}-lifecycle`;
    const csv = `order_id,customer_id,order_date,order_amount,status\n${ord},cust_1001,2026-12-01T10:00:00Z,50.00,PAID\n`;

    const res = await request(app)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv), {
        filename: 'lifecycle.csv',
        contentType: 'text/csv',
      });

    assert.equal(res.status, 202);
    createdImportIds.push(res.body.importId);
    assert.equal(res.body.status, 'QUEUED');

    await app.orderImportService.processQueuedImport({
      importId: res.body.importId,
      attemptNumber: 1,
    });

    assert.deepEqual(seenStatusesDuringInsert, [{ status: 'PROCESSING', completedAt: null }]);

    const finalImport = await importRepository.findImportById(res.body.importId);
    assert.equal(finalImport.status, 'COMPLETED');
    assert.ok(finalImport.completed_at instanceof Date);
  });

  it('marks import UPLOAD_FAILED when GCS upload fails and FAILED when worker shard transaction fails permanently', async () => {
    // 1. GCS upload failure
    const gcsFailApp = buildAppWithGcs(createMockGcsAdapter({ failAfterChunks: 1 }));
    const ordGcs = `ord-${testRunTag}-gcsfail`;
    const csv1 = `order_id,customer_id,order_date,order_amount,status\n${ordGcs},cust_1001,2026-12-01T10:00:00Z,10.00,PAID\n`;

    const gcsFailRes = await request(gcsFailApp)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv1), {
        filename: 'gcs-fail.csv',
        contentType: 'text/csv',
      });

    assert.equal(gcsFailRes.status, 502);
    assert.equal(gcsFailRes.body.error.code, 'GCS_UPLOAD_FAILED');

    const failedGcsRow = await manager
      .getControlPool()
      .query(
        "SELECT id, status, error_summary FROM imports WHERE original_filename = 'gcs-fail.csv' ORDER BY created_at DESC LIMIT 1"
      );
    createdImportIds.push(failedGcsRow.rows[0].id);
    assert.equal(failedGcsRow.rows[0].status, 'UPLOAD_FAILED');
    assert.match(failedGcsRow.rows[0].error_summary, /simulated network reset/);

    // 2. Shard DB failure mid-import during background worker execution
    const failingOrderRepo = {
      async insertOrderBatch() {
        throw new Error('simulated shard commit failure');
      },
    };
    const dbFailApp = buildAppWithGcs(createMockGcsAdapter(), {
      orderRepository: failingOrderRepo,
    });
    const csv2 = `order_id,customer_id,order_date,order_amount,status\nord-${testRunTag}-dbfail,cust_1001,2026-12-01T10:00:00Z,10.00,PAID\n`;

    const dbFailRes = await request(dbFailApp)
      .post('/upload-orders')
      .set('Authorization', `Bearer ${devAuthConfig.token}`)
      .attach('file', Buffer.from(csv2), {
        filename: 'db-fail.csv',
        contentType: 'text/csv',
      });

    assert.equal(dbFailRes.status, 202);
    createdImportIds.push(dbFailRes.body.importId);

    await assert.rejects(
      () =>
        dbFailApp.orderImportService.processQueuedImport({
          importId: dbFailRes.body.importId,
          attemptNumber: 1,
          willRetry: false,
        }),
      /simulated shard commit failure/
    );

    const failedDbRow = await manager
      .getControlPool()
      .query('SELECT id, status, error_summary FROM imports WHERE id = $1', [dbFailRes.body.importId]);
    assert.equal(failedDbRow.rows[0].status, 'FAILED');
    assert.match(failedDbRow.rows[0].error_summary, /simulated shard commit failure/);
  });

  it('aborts streaming ingestion and marks import UPLOAD_FAILED when the client disconnects mid-upload', async () => {
    const app = buildAppWithGcs(createMockGcsAdapter());
    const server = app.listen(0);
    const { port } = server.address();

    try {
      const boundary = '----DisconnectTestBoundary12345';
      const headerPart =
        `--${boundary}\r\n` +
        `Content-Disposition: form-data; name="file"; filename="disconnect-${testRunTag}.csv"\r\n` +
        `Content-Type: text/csv\r\n\r\n` +
        `order_id,customer_id,order_date,order_amount,status\n` +
        `ord-${testRunTag}-partial,cust_1001,2026-12-01T10:00:00Z,12.00,PAID\n`;

      await new Promise((resolve) => {
        const req = http.request(
          {
            hostname: '127.0.0.1',
            port,
            path: '/upload-orders',
            method: 'POST',
            headers: {
              Authorization: `Bearer ${devAuthConfig.token}`,
              'Content-Type': `multipart/form-data; boundary=${boundary}`,
            },
          },
          () => resolve()
        );

        req.on('error', () => resolve());
        req.write(headerPart);

        setTimeout(() => {
          req.destroy();
          setTimeout(resolve, 150);
        }, 40);
      });

      // Allow async catch handler to persist FAILED status
      await new Promise((resolve) => setTimeout(resolve, 150));

      const disconnectedRow = await manager
        .getControlPool()
        .query(
          'SELECT id, status, error_summary FROM imports WHERE original_filename = $1 ORDER BY created_at DESC LIMIT 1',
          [`disconnect-${testRunTag}.csv`]
        );

      assert.ok(disconnectedRow.rows[0], 'Expected import row to be recorded before disconnect');
      createdImportIds.push(disconnectedRow.rows[0].id);
      assert.equal(disconnectedRow.rows[0].status, 'UPLOAD_FAILED');
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});
