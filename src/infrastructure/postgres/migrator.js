const fs = require('fs/promises');
const path = require('path');

const CREATE_MIGRATIONS_TABLE_SQL = `
  CREATE TABLE IF NOT EXISTS schema_migrations (
    filename TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
`;

/**
 * Apply sorted `.sql` migrations inside a directory to a single PostgreSQL pool.
 * Each unapplied file executes inside a transaction and is recorded in `schema_migrations`.
 * @param {import('pg').Pool} pool
 * @param {string} migrationsDir
 * @param {{ logger?: import('pino').Logger, targetName?: string }} [options]
 */
async function runMigrationsInDirectory(pool, migrationsDir, options = {}) {
  const { logger, targetName = 'database' } = options;

  const entries = await fs.readdir(migrationsDir, { withFileTypes: true });
  const migrationFiles = entries
    .filter((entry) => entry.isFile() && entry.name.endsWith('.sql'))
    .map((entry) => entry.name)
    .sort();

  const client = await pool.connect();
  const applied = [];
  const skipped = [];

  try {
    await client.query(CREATE_MIGRATIONS_TABLE_SQL);

    const existingResult = await client.query('SELECT filename FROM schema_migrations');
    const alreadyApplied = new Set(existingResult.rows.map((row) => row.filename));

    for (const filename of migrationFiles) {
      if (alreadyApplied.has(filename)) {
        skipped.push(filename);
        continue;
      }

      const fullPath = path.join(migrationsDir, filename);
      const sql = await fs.readFile(fullPath, 'utf8');

      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query('INSERT INTO schema_migrations (filename) VALUES ($1)', [filename]);
        await client.query('COMMIT');
        applied.push(filename);

        if (logger) {
          logger.info({ targetName, filename }, 'Applied SQL migration');
        }
      } catch (err) {
        await client.query('ROLLBACK');
        if (logger) {
          logger.error({ targetName, filename, errMessage: err.message }, 'SQL migration failed');
        }
        throw err;
      }
    }
  } finally {
    client.release();
  }

  return { targetName, applied, skipped };
}

/**
 * Run control migrations on the control pool and shard migrations across all configured shard pools.
 * @param {ReturnType<import('./poolManager').createPostgresManager>} postgresManager
 * @param {{ migrationsRoot?: string, logger?: import('pino').Logger }} [options]
 */
async function runAllMigrations(postgresManager, options = {}) {
  const migrationsRoot =
    options.migrationsRoot || path.resolve(process.cwd(), 'database', 'migrations');
  const logger = options.logger;

  const controlDir = path.join(migrationsRoot, 'control');
  const shardsDir = path.join(migrationsRoot, 'shards');

  const controlResult = await runMigrationsInDirectory(
    postgresManager.getControlPool(),
    controlDir,
    { logger, targetName: 'control' }
  );

  const shardResults = [];
  for (const [shardId, shardPool] of postgresManager.getAllShardPools()) {
    const result = await runMigrationsInDirectory(shardPool, shardsDir, {
      logger,
      targetName: shardId,
    });
    shardResults.push(result);
  }

  return {
    control: controlResult,
    shards: shardResults,
  };
}

module.exports = {
  runMigrationsInDirectory,
  runAllMigrations,
};
