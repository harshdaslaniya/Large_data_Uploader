const crypto = require('crypto');
const { Readable } = require('stream');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const {
  loadEnv,
  requireDatabaseConfig,
  requireDevAuthConfig,
} = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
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
const { buildObjectName } = require('../src/infrastructure/gcs/gcsAdapter');
const { AppError } = require('../src/middlewares/errorHandler');

function createInMemoryGcsAdapter({ failUpload = false } = {}) {
  const objects = new Map();
  let readCallCount = 0;

  return {
    objects,
    getReadCallCount: () => readCallCount,
    async uploadStream({ importId, filename, contentType, stream, timestamp }) {
      const chunks = [];
      for await (const chunk of stream) {
        if (failUpload) {
          throw new AppError('GCS upload failed: simulated outage', {
            statusCode: 502,
            code: 'GCS_UPLOAD_FAILED',
          });
        }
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
      readCallCount += 1;
      const buf = objects.get(objectName);
      if (!buf) {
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
      return Readable.from([buf]);
    },
  };
}

describe('Async Import Service & Worker-Safe Idempotency (Live PostgreSQL)', () => {
  let config;
  let devAuthConfig;
  let manager;
  let shardRouter;
  let importRepository;
  let orderRegistryRepository;
  const logger = createLogger({ level: 'silent' });
  const runTag = crypto.randomUUID().slice(0, 8);
  const createdImportIds = [];

  function buildService({
    gcsAdapter,
    importQueue = {
      async enqueueImportJob({ importId }) {
        return { jobId: importId, queueName: 'order-imports' };
      },
    },
    customPoolGetter,
    batchSize = 10,
    errorBatchSize = 10,
  }) {
    const getShardPoolById = customPoolGetter || ((id) => manager.getShardPool(id));
    const effectiveRouter = customPoolGetter
      ? {
          async resolveOrderTarget(customerId, options) {
            const target = await shardRouter.resolveOrderTarget(customerId, options);
            return { ...target, pool: getShardPoolById(target.physicalShardId) };
          },
        }
      : shardRouter;

    const orderRepository = createOrderRepository({
      shardRouter: effectiveRouter,
      orderRegistryRepository,
      getShardPoolById,
      logger,
    });

    return createOrderImportService({
      gcsStorageAdapter: gcsAdapter,
      gcsBucketName: 'mock-orders-bucket',
      importRepository,
      orderRepository,
      importQueue,
      batchSize,
      errorBatchSize,
      logger,
    });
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

  it('transitions UPLOADING -> QUEUED on enqueueOrderCsvUpload and records UPLOAD_FAILED / FAILED on errors', async () => {
    const enqueued = [];
    const gcsOk = createInMemoryGcsAdapter();
    const serviceOk = buildService({
      gcsAdapter: gcsOk,
      importQueue: {
        async enqueueImportJob(job) {
          enqueued.push(job);
          return { jobId: job.importId, queueName: 'order-imports' };
        },
      },
    });

    const csv = 'order_id,customer_id,order_date,order_amount,status\no1,cust_1001,2026-12-01T10:00:00Z,10.00,PAID\n';
    const queued = await serviceOk.enqueueOrderCsvUpload({
      filename: 'enqueue-ok.csv',
      stream: Readable.from([csv]),
      uploadedByUserId: devAuthConfig.userId,
    });
    createdImportIds.push(queued.importId);

    assert.equal(queued.status, 'QUEUED');
    assert.equal(enqueued.length, 1);
    assert.equal(enqueued[0].importId, queued.importId);
    const dbRow = await importRepository.findImportById(queued.importId);
    assert.equal(dbRow.status, 'QUEUED');
    assert.ok(dbRow.queued_at);

    // GCS failure -> UPLOAD_FAILED, queue NOT called
    let enqueueCalledOnGcsFail = false;
    const serviceGcsFail = buildService({
      gcsAdapter: createInMemoryGcsAdapter({ failUpload: true }),
      importQueue: {
        async enqueueImportJob() {
          enqueueCalledOnGcsFail = true;
          return {};
        },
      },
    });

    await assert.rejects(
      () =>
        serviceGcsFail.enqueueOrderCsvUpload({
          filename: `gcs-fail-${runTag}.csv`,
          stream: Readable.from([csv]),
        }),
      (err) => err.code === 'GCS_UPLOAD_FAILED'
    );
    assert.equal(enqueueCalledOnGcsFail, false);
    const uploadFailedRow = await manager
      .getControlPool()
      .query('SELECT id, status FROM imports WHERE original_filename = $1 LIMIT 1', [
        `gcs-fail-${runTag}.csv`,
      ]);
    createdImportIds.push(uploadFailedRow.rows[0].id);
    assert.equal(uploadFailedRow.rows[0].status, 'UPLOAD_FAILED');

    // Queue failure -> FAILED with 503 QUEUE_ENQUEUE_FAILED
    const serviceQueueFail = buildService({
      gcsAdapter: createInMemoryGcsAdapter(),
      importQueue: {
        async enqueueImportJob() {
          throw new Error('Redis connection refused');
        },
      },
    });

    await assert.rejects(
      () =>
        serviceQueueFail.enqueueOrderCsvUpload({
          filename: `queue-fail-${runTag}.csv`,
          stream: Readable.from([csv]),
        }),
      (err) => err.code === 'QUEUE_ENQUEUE_FAILED' && err.statusCode === 503
    );
    const queueFailedRow = await manager
      .getControlPool()
      .query('SELECT id, status, error_summary FROM imports WHERE original_filename = $1 LIMIT 1', [
        `queue-fail-${runTag}.csv`,
      ]);
    createdImportIds.push(queueFailedRow.rows[0].id);
    assert.equal(queueFailedRow.rows[0].status, 'FAILED');
    assert.match(queueFailedRow.rows[0].error_summary, /Redis connection refused/);
  });

  it('skips completed imports as idempotent no-ops when the same job executes twice', async () => {
    const gcs = createInMemoryGcsAdapter();
    const service = buildService({ gcsAdapter: gcs });
    const ord = `ord-${runTag}-noop`;
    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${ord},cust_1001,2026-12-01T10:00:00Z,33.50,PAID`,
    ].join('\n');

    const queued = await service.enqueueOrderCsvUpload({
      filename: 'noop.csv',
      stream: Readable.from([csv]),
    });
    createdImportIds.push(queued.importId);

    const firstRun = await service.processQueuedImport({ importId: queued.importId });
    assert.equal(firstRun.status, 'COMPLETED');
    assert.equal(firstRun.skippedAlreadyCompleted, false);
    assert.equal(firstRun.insertedRows, 1);
    assert.equal(gcs.getReadCallCount(), 1);

    const secondRun = await service.processQueuedImport({ importId: queued.importId });
    assert.equal(secondRun.status, 'COMPLETED');
    assert.equal(secondRun.skippedAlreadyCompleted, true);
    assert.equal(secondRun.insertedRows, 1);
    // GCS stream was NOT opened a second time
    assert.equal(gcs.getReadCallCount(), 1);
  });

  it('retries cleanly after partial shard commits without premature FAILED status or duplicate import_errors', async () => {
    const gcs = createInMemoryGcsAdapter();
    const s1Ord = `ord-${runTag}-part-s1`;
    const s2Ord = `ord-${runTag}-part-s2`;

    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${s1Ord},cust_1002,2026-12-01T10:00:00Z,10.00,PAID`,
      `${s2Ord},cust_1001,2026-12-01T10:01:00Z,20.00,PAID`,
      `bad-${runTag},cust_1001,invalid-date,20.00,PAID`,
    ].join('\n');

    const enqueueService = buildService({ gcsAdapter: gcs });
    const queued = await enqueueService.enqueueOrderCsvUpload({
      filename: 'retry-partial.csv',
      stream: Readable.from([csv]),
    });
    createdImportIds.push(queued.importId);

    // Attempt 1: shard_1 commits, error row 3 inserts, shard_2 fails with transient ECONNRESET (willRetry = true)
    const failingShard2Service = buildService({
      gcsAdapter: gcs,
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
                  throw Object.assign(new Error('transient shard_2 reset'), { code: 'ECONNRESET' });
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

    await assert.rejects(
      () =>
        failingShard2Service.processQueuedImport({
          importId: queued.importId,
          attemptNumber: 1,
          willRetry: true,
        }),
      /transient shard_2 reset/
    );

    // Status must stay QUEUED (NOT FAILED) while retry is pending, with retry_count = 1
    const afterAttempt1 = await importRepository.findImportById(queued.importId);
    assert.equal(afterAttempt1.status, 'QUEUED');
    assert.equal(afterAttempt1.retry_count, 1);
    assert.equal(afterAttempt1.completed_at, null);
    assert.equal(afterAttempt1.inserted_rows, 1);

    // Attempt 2: shard_2 is healthy
    const healthyService = buildService({ gcsAdapter: gcs });
    const attempt2 = await healthyService.processQueuedImport({
      importId: queued.importId,
      attemptNumber: 2,
      willRetry: false,
    });

    assert.equal(attempt2.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(attempt2.insertedRows, 1); // s2Ord inserted
    assert.equal(attempt2.duplicateRows, 1); // s1Ord already committed on shard_1

    const finalImport = await importRepository.findImportById(queued.importId);
    assert.equal(finalImport.status, 'COMPLETED_WITH_ERRORS');
    assert.equal(finalImport.retry_count, 1);
    assert.ok(finalImport.completed_at);

    // import_errors must have only 1 row for row_number = 3 (no duplicates from retry)
    const errRows = await manager
      .getControlPool()
      .query('SELECT row_number FROM import_errors WHERE import_id = $1', [queued.importId]);
    assert.equal(errRows.rowCount, 1);
    assert.equal(errRows.rows[0].row_number, 3);
  });

  it('recovers stale PENDING claims for the same importId even while status is PROCESSING, while blocking other active imports', async () => {
    const gcs = createInMemoryGcsAdapter();
    const service = buildService({ gcsAdapter: gcs });

    const committedStaleOrd = `ord-${runTag}-stale-committed`;
    const absentStaleOrd = `ord-${runTag}-stale-absent`;
    const otherActiveOrd = `ord-${runTag}-other-active`;

    const csv = [
      'order_id,customer_id,order_date,order_amount,status',
      `${committedStaleOrd},cust_1002,2026-12-01T10:00:00Z,10.00,PAID`,
      `${absentStaleOrd},cust_1001,2026-12-01T10:01:00Z,20.00,PAID`,
      `${otherActiveOrd},cust_1001,2026-12-01T10:02:00Z,30.00,PAID`,
    ].join('\n');

    const queued = await service.enqueueOrderCsvUpload({
      filename: 'stale-recovery.csv',
      stream: Readable.from([csv]),
    });
    createdImportIds.push(queued.importId);

    // Simulate a stalled worker crash mid-batch: status is STILL 'PROCESSING'
    await manager
      .getControlPool()
      .query("UPDATE imports SET status = 'PROCESSING' WHERE id = $1", [queued.importId]);

    const staleClaimToken = crypto.randomUUID();
    await manager.getShardPool('shard_1').query(
      `
        INSERT INTO orders (order_id, customer_id, order_date, order_amount, status, virtual_shard_id, import_id)
        VALUES ($1, 'cust_1002', '2026-12-01T10:00:00Z', 10.00, 'PAID', 52, $2)
      `,
      [committedStaleOrd, queued.importId]
    );

    // Create another DIFFERENT active PROCESSING import owning otherActiveOrd
    const otherActiveImportId = crypto.randomUUID();
    const otherActiveToken = crypto.randomUUID();
    createdImportIds.push(otherActiveImportId);
    await manager.getControlPool().query(
      `
        INSERT INTO imports (id, original_filename, gcs_bucket, gcs_object_name, status)
        VALUES ($1, 'other-active.csv', 'mock-orders-bucket', 'imports/other.csv', 'PROCESSING')
      `,
      [otherActiveImportId]
    );

    await manager.getControlPool().query(
      `
        INSERT INTO order_registry (order_id, customer_id, virtual_shard_id, physical_shard_id, import_id, claim_token, state)
        VALUES
          ($1, 'cust_1002', 52, 'shard_1', $4, $5, 'PENDING'),
          ($2, 'cust_1001', 7, 'shard_2', $4, $5, 'PENDING'),
          ($3, 'cust_1001', 7, 'shard_2', $6, $7, 'PENDING')
      `,
      [
        committedStaleOrd,
        absentStaleOrd,
        otherActiveOrd,
        queued.importId,
        staleClaimToken,
        otherActiveImportId,
        otherActiveToken,
      ]
    );

    const recovered = await service.processQueuedImport({
      importId: queued.importId,
      attemptNumber: 2,
      willRetry: false,
    });

    assert.equal(recovered.status, 'COMPLETED');
    assert.equal(recovered.insertedRows, 1); // absentStaleOrd reclaimed & inserted
    assert.equal(recovered.duplicateRows, 2); // committedStaleOrd promoted + otherActiveOrd untouched

    const regRows = await manager
      .getControlPool()
      .query(
        'SELECT order_id, import_id, claim_token, state FROM order_registry WHERE order_id = ANY($1::text[]) ORDER BY order_id',
        [[committedStaleOrd, absentStaleOrd, otherActiveOrd]]
      );
    const byId = Object.fromEntries(regRows.rows.map((r) => [r.order_id, r]));

    assert.equal(byId[committedStaleOrd].state, 'COMMITTED');
    assert.equal(byId[absentStaleOrd].state, 'COMMITTED');
    // Different active import's PENDING claim was NOT stolen!
    assert.equal(byId[otherActiveOrd].state, 'PENDING');
    assert.equal(byId[otherActiveOrd].import_id, otherActiveImportId);
    assert.equal(byId[otherActiveOrd].claim_token, otherActiveToken);
  });

  it('marks permanent validation failures as FAILED immediately even when willRetry is true', async () => {
    const gcs = createInMemoryGcsAdapter();
    const service = buildService({ gcsAdapter: gcs });
    const badHeaderCsv = 'order_id,customer_id\n1,2\n';

    const queued = await service.enqueueOrderCsvUpload({
      filename: 'bad-headers.csv',
      stream: Readable.from([badHeaderCsv]),
    });
    createdImportIds.push(queued.importId);

    await assert.rejects(
      () =>
        service.processQueuedImport({
          importId: queued.importId,
          attemptNumber: 1,
          willRetry: true,
        }),
      (err) => err.code === 'MISSING_CSV_HEADERS' && err.isPermanent === true
    );

    const dbRow = await importRepository.findImportById(queued.importId);
    assert.equal(dbRow.status, 'FAILED');
    assert.ok(dbRow.completed_at);
  });
});
