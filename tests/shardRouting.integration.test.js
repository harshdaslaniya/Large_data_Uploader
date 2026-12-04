const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { loadEnv, requireDatabaseConfig } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');
const { runAllMigrations } = require('../src/infrastructure/postgres/migrator');
const {
  createShardRegistryRepository,
} = require('../src/modules/shards/shardRegistryRepository');
const { createShardRouter } = require('../src/modules/shards/shardRouter');

describe('Shard Routing Live PostgreSQL Integration (Control + Shards)', () => {
  let config;
  let manager;
  let registryRepo;
  let router;

  before(async () => {
    config = loadEnv();
    const dbConfig = requireDatabaseConfig(config);
    const logger = createLogger({ level: 'silent' });
    manager = createPostgresManager({ ...dbConfig, logger });
    await runAllMigrations(manager);

    registryRepo = createShardRegistryRepository(manager.getControlPool());
    await registryRepo.seedInitialMappings({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      physicalShardIds: manager.getShardIds(),
    });

    router = createShardRouter({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      cacheTtlMs: config.SHARD_REGISTRY_CACHE_TTL_MS,
      registryRepository: registryRepo,
      postgresManager: manager,
      logger,
    });
  });

  after(async () => {
    if (manager) {
      await manager.closeAll();
    }
  });

  it('seeds shard_registry idempotently across configured physical shards', async () => {
    const rerun = await registryRepo.seedInitialMappings({
      virtualShardCount: config.VIRTUAL_SHARD_COUNT,
      physicalShardIds: manager.getShardIds(),
    });

    assert.equal(rerun.totalVirtualShards, config.VIRTUAL_SHARD_COUNT);
    assert.equal(rerun.insertedCount, 0);
    assert.equal(rerun.skippedCount, config.VIRTUAL_SHARD_COUNT);

    const rows = await registryRepo.listAllMappings();
    assert.equal(rows.length, config.VIRTUAL_SHARD_COUNT);
  });

  it('routes customers through live shard_registry to the expected PostgreSQL shard pools', async () => {
    // cust_1001 -> v64 = 7 (shard_2 / orders_shard_2)
    // cust_1002 -> v64 = 52 (shard_1 / orders_shard_1)
    const target1001 = await router.resolveOrderTarget('cust_1001');
    const target1002 = await router.resolveOrderTarget('cust_1002');

    assert.equal(target1001.virtualShardId, 7);
    assert.equal(target1001.physicalShardId, 'shard_2');
    assert.equal(target1002.virtualShardId, 52);
    assert.equal(target1002.physicalShardId, 'shard_1');

    const dbRes1 = await target1001.pool.query('SELECT current_database() AS db_name');
    const dbRes2 = await target1002.pool.query('SELECT current_database() AS db_name');

    assert.equal(dbRes1.rows[0].db_name, 'orders_shard_2');
    assert.equal(dbRes2.rows[0].db_name, 'orders_shard_1');

    const stats = router.getCacheStats();
    assert.equal(stats.entriesLoaded, config.VIRTUAL_SHARD_COUNT);
  });
});
