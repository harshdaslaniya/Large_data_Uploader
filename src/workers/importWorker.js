const { Worker, UnrecoverableError } = require('bullmq');
const {
  loadEnv,
  requireDatabaseConfig,
  requireGcsConfig,
  requireQueueConfig,
} = require('../config/env');
const { createLogger } = require('../utils/logger');
const { createPostgresManager } = require('../infrastructure/postgres/poolManager');
const { createGcsStorageAdapter } = require('../infrastructure/gcs/gcsAdapter');
const { createShardRegistryRepository } = require('../modules/shards/shardRegistryRepository');
const { createShardRouter } = require('../modules/shards/shardRouter');
const { createImportRepository } = require('../modules/imports/importRepository');
const { createOrderRegistryRepository } = require('../modules/orders/orderRegistryRepository');
const { createOrderRepository } = require('../modules/orders/orderRepository');
const { createOrderImportService } = require('../modules/imports/orderImportService');
const { isPermanentImportError } = require('../modules/imports/importErrorClassifier');
const {
  createRedisConnection,
  closeRedisConnection,
} = require('../infrastructure/queue/redisConnection');

/**
 * Create a BullMQ Worker that processes queued CSV order imports.
 *
 * @param {{
 *   queueName: string,
 *   connection: import('ioredis').Redis | object,
 *   concurrency?: number,
 *   orderImportService: { processQueuedImport: Function },
 *   logger?: import('pino').Logger,
 *   WorkerClass?: typeof Worker
 * }} options
 */
function createImportWorker({
  queueName,
  connection,
  concurrency = 2,
  orderImportService,
  logger,
  WorkerClass = Worker,
}) {
  if (!queueName || !connection || !orderImportService) {
    throw new Error('queueName, connection, and orderImportService are required');
  }

  const worker = new WorkerClass(
    queueName,
    async (job) => {
      const startedNs = process.hrtime.bigint();
      const importId = job?.data?.importId;
      const attemptNumber = (job?.attemptsMade || 0) + 1;
      const maxAttempts = job?.opts?.attempts || 1;
      const willRetry = attemptNumber < maxAttempts;

      if (!importId || typeof importId !== 'string') {
        throw new UnrecoverableError('BullMQ job payload is missing required importId');
      }

      const jobLogger = logger
        ? logger.child({ importId, jobId: job.id, attemptNumber })
        : undefined;

      if (jobLogger) {
        jobLogger.info(
          { maxAttempts, willRetry },
          'Worker picked up order import job'
        );
      }

      try {
        const result = await orderImportService.processQueuedImport({
          importId,
          attemptNumber,
          willRetry,
          logger: jobLogger,
        });

        const durationMs = Number((Number(process.hrtime.bigint() - startedNs) / 1e6).toFixed(2));
        if (jobLogger) {
          jobLogger.info(
            {
              durationMs,
              status: result.status,
              skippedAlreadyCompleted: result.skippedAlreadyCompleted,
              insertedRows: result.insertedRows,
              duplicateRows: result.duplicateRows,
              invalidRows: result.invalidRows,
            },
            'Worker finished order import job'
          );
        }

        return result;
      } catch (err) {
        const durationMs = Number((Number(process.hrtime.bigint() - startedNs) / 1e6).toFixed(2));
        const isPermanent = Boolean(err?.isPermanent) || isPermanentImportError(err);

        if (jobLogger) {
          jobLogger.error(
            {
              durationMs,
              maxAttempts,
              willRetry: willRetry && !isPermanent,
              isPermanent,
              errCode: err?.code,
              errMessage: err?.message,
            },
            'Worker import job attempt failed'
          );
        }

        if (isPermanent) {
          throw new UnrecoverableError(err.message || 'Permanent import validation error');
        }

        throw err;
      }
    },
    {
      connection,
      concurrency,
    }
  );

  worker.on('completed', (job, result) => {
    if (logger) {
      logger.info(
        {
          jobId: job?.id,
          importId: job?.data?.importId,
          status: result?.status,
        },
        'BullMQ job completed'
      );
    }
  });

  worker.on('failed', (job, err) => {
    if (logger) {
      logger.warn(
        {
          jobId: job?.id,
          importId: job?.data?.importId,
          attemptsMade: job?.attemptsMade,
          maxAttempts: job?.opts?.attempts,
          errMessage: err?.message,
        },
        'BullMQ job failed'
      );
    }
  });

  worker.on('error', (err) => {
    if (logger) {
      logger.error({ errMessage: err?.message, errCode: err?.code }, 'BullMQ worker error');
    }
  });

  return worker;
}

/**
 * Standalone worker process entrypoint (`node src/workers/importWorker.js`).
 */
function startWorker() {
  const config = loadEnv();
  const dbConfig = requireDatabaseConfig(config);
  const gcsConfig = requireGcsConfig(config);
  const queueConfig = requireQueueConfig(config);

  const logger = createLogger({
    level: config.LOG_LEVEL,
    service: `${config.SERVICE_NAME}-worker`,
    environment: config.NODE_ENV,
  });

  const postgresManager = createPostgresManager({ ...dbConfig, logger });
  const gcsStorageAdapter = createGcsStorageAdapter({ ...gcsConfig, logger });
  const registryRepository = createShardRegistryRepository(postgresManager.getControlPool());
  const shardRouter = createShardRouter({
    virtualShardCount: config.VIRTUAL_SHARD_COUNT,
    cacheTtlMs: config.SHARD_REGISTRY_CACHE_TTL_MS,
    registryRepository,
    postgresManager,
    logger,
  });
  const importRepository = createImportRepository(postgresManager.getControlPool());
  const orderRegistryRepository = createOrderRegistryRepository(postgresManager.getControlPool());
  const orderRepository = createOrderRepository({
    shardRouter,
    orderRegistryRepository,
    getShardPoolById: (id) => postgresManager.getShardPool(id),
    logger,
  });

  const orderImportService = createOrderImportService({
    gcsStorageAdapter,
    gcsBucketName: gcsConfig.bucketName,
    importRepository,
    orderRepository,
    batchSize: config.BATCH_SIZE,
    errorBatchSize: config.ERROR_BATCH_SIZE,
    logger,
  });

  const redisConnection = createRedisConnection({
    redisUrl: queueConfig.redisUrl,
    logger,
  });

  const worker = createImportWorker({
    queueName: queueConfig.queueName,
    connection: redisConnection,
    concurrency: queueConfig.workerConcurrency,
    orderImportService,
    logger,
  });

  logger.info(
    {
      queueName: queueConfig.queueName,
      concurrency: queueConfig.workerConcurrency,
      jobAttempts: queueConfig.jobAttempts,
      jobBackoffMs: queueConfig.jobBackoffMs,
    },
    'Order import BullMQ worker started'
  );

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    logger.info({ signal }, 'Worker shutdown signal received');

    try {
      await worker.close();
      await closeRedisConnection(redisConnection);
      await postgresManager.closeAll();
      logger.info('Worker closed cleanly');
      process.exit(0);
    } catch (err) {
      logger.error({ errMessage: err.message }, 'Error during worker shutdown');
      process.exit(1);
    }
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  return {
    worker,
    shutdown,
  };
}

if (require.main === module) {
  startWorker();
}

module.exports = {
  createImportWorker,
  startWorker,
};
