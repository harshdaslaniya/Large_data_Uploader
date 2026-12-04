const { loadEnv, requireDatabaseConfig } = require('../../config/env');
const { createLogger } = require('../../utils/logger');
const { createPostgresManager } = require('./poolManager');
const { runAllMigrations } = require('./migrator');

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
    const summary = await runAllMigrations(postgresManager, { logger });
    logger.info({ summary }, 'All PostgreSQL migrations completed');
  } finally {
    await postgresManager.closeAll();
  }
}

if (require.main === module) {
  main().catch((err) => {
    console.error('Migration failed:', err.message);
    process.exit(1);
  });
}

module.exports = {
  main,
};
