const { Pool } = require('pg');

/**
 * Manage independent pg.Pool instances for the control database and N configured shard databases.
 * @param {{
 *   controlDatabaseUrl: string,
 *   shards: ReadonlyArray<{ shardId: string, connectionString: string }>,
 *   poolConfig?: { max?: number, idleTimeoutMillis?: number, connectionTimeoutMillis?: number },
 *   logger?: import('pino').Logger,
 *   PoolClass?: typeof Pool
 * }} options
 */
function createPostgresManager({
  controlDatabaseUrl,
  shards,
  poolConfig = {},
  logger,
  PoolClass = Pool,
}) {
  if (!controlDatabaseUrl) {
    throw new Error('controlDatabaseUrl is required');
  }
  if (!Array.isArray(shards) || shards.length === 0) {
    throw new Error('At least one physical shard database must be configured');
  }

  const basePoolOptions = {
    max: poolConfig.max ?? 10,
    idleTimeoutMillis: poolConfig.idleTimeoutMillis ?? 30000,
    connectionTimeoutMillis: poolConfig.connectionTimeoutMillis ?? 5000,
  };

  function createNamedPool(poolName, connectionString) {
    const pool = new PoolClass({
      connectionString,
      ...basePoolOptions,
    });

    pool.on('error', (err) => {
      if (logger) {
        logger.error({ poolName, errMessage: err.message, code: err.code }, 'Unexpected idle PostgreSQL client error');
      }
    });

    return pool;
  }

  const controlPool = createNamedPool('control', controlDatabaseUrl);
  const shardPools = new Map();

  for (const shard of shards) {
    if (shardPools.has(shard.shardId)) {
      throw new Error(`Duplicate physical shard configuration: ${shard.shardId}`);
    }
    shardPools.set(shard.shardId, createNamedPool(shard.shardId, shard.connectionString));
  }

  async function pingPool(pool) {
    const result = await pool.query('SELECT 1 AS ok, current_database() AS database_name');
    return {
      ok: result.rows[0]?.ok === 1,
      database: result.rows[0]?.database_name,
    };
  }

  return {
    getControlPool() {
      return controlPool;
    },

    getShardPool(physicalShardId) {
      const pool = shardPools.get(physicalShardId);
      if (!pool) {
        throw new Error(`Unknown physical shard ID: ${physicalShardId}`);
      }
      return pool;
    },

    getShardIds() {
      return Array.from(shardPools.keys());
    },

    getAllShardPools() {
      return Array.from(shardPools.entries());
    },

    async checkHealth() {
      const control = await pingPool(controlPool);
      const shardResults = {};

      await Promise.all(
        Array.from(shardPools.entries()).map(async ([shardId, pool]) => {
          shardResults[shardId] = await pingPool(pool);
        })
      );

      const allShardsHealthy = Object.values(shardResults).every((item) => item.ok);
      return {
        ok: control.ok && allShardsHealthy,
        control,
        shards: shardResults,
      };
    },

    async closeAll() {
      await Promise.all([
        controlPool.end(),
        ...Array.from(shardPools.values()).map((pool) => pool.end()),
      ]);
    },
  };
}

module.exports = {
  createPostgresManager,
};
