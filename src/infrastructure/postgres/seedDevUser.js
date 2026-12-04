const { loadEnv, requireDatabaseConfig, requireDevAuthConfig } = require('../../config/env');
const { createLogger } = require('../../utils/logger');
const { createPostgresManager } = require('./poolManager');
const { createUserRepository } = require('../../modules/users/userRepository');

/**
 * Seed the development-only demo admin user into the control database idempotently.
 */
async function main() {
  const config = loadEnv();
  const dbConfig = requireDatabaseConfig(config);
  const devAuth = requireDevAuthConfig(config);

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
    const userRepo = createUserRepository(postgresManager.getControlPool());
    const result = await userRepo.seedDevAdminUser({
      id: devAuth.userId,
      name: devAuth.userName,
      email: devAuth.userEmail,
    });

    logger.info(
      {
        created: result.created,
        userId: result.user?.id,
        role: result.user?.role,
      },
      'Development-only demo admin seed completed'
    );
  } finally {
    await postgresManager.closeAll();
  }
}

if (require.main === module) {
  main().catch((err) => {
    console.error('Dev seed failed:', err.message);
    process.exit(1);
  });
}

module.exports = {
  main,
};
