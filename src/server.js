const {
  loadEnv,
  requireDatabaseConfig,
  requireDevAuthConfig,
  requireGcsConfig,
  requireQueueConfig,
} = require('./config/env');
const { createLogger } = require('./utils/logger');
const { createApp } = require('./app');
const { createPostgresManager } = require('./infrastructure/postgres/poolManager');
const { createGcsStorageAdapter } = require('./infrastructure/gcs/gcsAdapter');
const {
  createRedisConnection,
  closeRedisConnection,
} = require('./infrastructure/queue/redisConnection');
const { createImportQueue } = require('./infrastructure/queue/importQueue');
const { createUserRepository } = require('./modules/users/userRepository');
const { createShardRegistryRepository } = require('./modules/shards/shardRegistryRepository');
const { createShardRouter } = require('./modules/shards/shardRouter');
const { createImportRepository } = require('./modules/imports/importRepository');
const { createOrderRegistryRepository } = require('./modules/orders/orderRegistryRepository');
const { createOrderRepository } = require('./modules/orders/orderRepository');
const { createOrderImportService } = require('./modules/imports/orderImportService');
const { createDevAuthMiddleware } = require('./middlewares/devAuth');

function startServer() {
  const config = loadEnv();
  const logger = createLogger({
    level: config.LOG_LEVEL,
    service: config.SERVICE_NAME,
    environment: config.NODE_ENV,
  });

  let postgresManager = null;
  let redisConnection = null;
  let importQueue = null;
  let devAuthMiddleware;
  let orderImportService;
  let orderRepository;
  let importRepository;

  if (config.CONTROL_DATABASE_URL && config.SHARDS) {
    const dbConfig = requireDatabaseConfig(config);
    postgresManager = createPostgresManager({ ...dbConfig, logger });

    if (
      config.NODE_ENV !== 'production' &&
      config.DEV_AUTH_TOKEN &&
      config.DEV_AUTH_USER_ID
    ) {
      const devAuthConfig = requireDevAuthConfig(config);
      const userRepository = createUserRepository(postgresManager.getControlPool());

      devAuthMiddleware = createDevAuthMiddleware({
        expectedToken: devAuthConfig.token,
        demoUserId: devAuthConfig.userId,
        userRepository,
        nodeEnv: config.NODE_ENV,
      });

      logger.warn('Development-only dummy Bearer auth middleware is enabled');
    }

    const registryRepository = createShardRegistryRepository(postgresManager.getControlPool());
    const shardRouter = createShardRouter({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      cacheTtlMs: config.SHARD_REGISTRY_CACHE_TTL_MS,
      registryRepository,
      postgresManager,
      logger,
    });
    importRepository = createImportRepository(postgresManager.getControlPool());
    const orderRegistryRepository = createOrderRegistryRepository(
      postgresManager.getControlPool()
    );
    orderRepository = createOrderRepository({
      shardRouter,
      orderRegistryRepository,
      getShardPoolById: (id) => postgresManager.getShardPool(id),
      logger,
    });

    if (config.GCP_PROJECT_ID && config.GCS_BUCKET_NAME) {
      const gcsConfig = requireGcsConfig(config);
      const queueConfig = requireQueueConfig(config);
      const gcsStorageAdapter = createGcsStorageAdapter({
        ...gcsConfig,
        logger,
      });

      redisConnection = createRedisConnection({
        redisUrl: queueConfig.redisUrl,
        logger,
      });
      importQueue = createImportQueue({
        queueName: queueConfig.queueName,
        connection: redisConnection,
        jobAttempts: queueConfig.jobAttempts,
        jobBackoffMs: queueConfig.jobBackoffMs,
        logger,
      });

      orderImportService = createOrderImportService({
        gcsStorageAdapter,
        gcsBucketName: gcsConfig.bucketName,
        importRepository,
        orderRepository,
        importQueue,
        batchSize: config.BATCH_SIZE,
        errorBatchSize: config.ERROR_BATCH_SIZE,
        logger,
      });

      logger.info('Order async upload queue and read APIs initialized');
    }
  }

  const app = createApp({
    config,
    logger,
    devAuthMiddleware,
    orderImportService,
    orderRepository,
    importRepository,
  });

  const server = app.listen(config.PORT, () => {
    logger.info({ port: config.PORT }, 'Server listening');
  });

  function shutdown(signal) {
    logger.info({ signal }, 'Shutdown signal received');
    server.close(async (err) => {
      if (err) {
        logger.error({ err }, 'Error while closing HTTP server');
        process.exit(1);
      }

      try {
        if (importQueue) {
          await importQueue.close();
        }
        if (redisConnection) {
          await closeRedisConnection(redisConnection);
        }
        if (postgresManager) {
          await postgresManager.closeAll();
        }
      } catch (closeErr) {
        logger.error({ err: closeErr }, 'Error during shutdown resource cleanup');
        process.exit(1);
      }

      logger.info('HTTP server closed cleanly');
      process.exit(0);
    });
  }

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  return server;
}

if (require.main === module) {
  startServer();
}

module.exports = {
  startServer,
};
