const { loadEnv, requireDatabaseConfig } = require('../../config/env');
const { createLogger } = require('../../utils/logger');
const { createPostgresManager } = require('./poolManager');
const { createShardRegistryRepository } = require('../../modules/shards/shardRegistryRepository');

/**
 * Idempotently populate `orders_control.shard_registry` across all configured physical shards.
 */
async function main() {
  const config = loadEnv();
  const dbConfig = requireDatabaseConfig(config);
  const logger = createLogger({
    level: config.LOG_LEVEL,
    service: config.SERVICE_NAME,
    environment: config.NODE_ENV,
  });

  const postgresManager = createPostgresManager({
    ...dbConfig,
    logger,
  });

  try {
    const registryRepo = createShardRegistryRepository(postgresManager.getControlPool());
    const physicalShardIds = postgresManager.getShardIds();
    const summary = await registryRepo.seedInitialMappings({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      physicalShardIds,
    });

    logger.info({ summary }, 'Shard registry seed completed');
  } finally {
    await postgresManager.closeAll();
  }
}

if (require.main === module) {
  main().catch((err) => {
    console.error('Shard registry seed failed:', err.message);
    process.exit(1);
  });
}

module.exports = {
  main,
};
