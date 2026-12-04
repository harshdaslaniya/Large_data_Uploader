const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { createLogger } = require('../src/utils/logger');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');
const { createShardRouter } = require('../src/modules/shards/shardRouter');

function buildMockMappings(virtualShardCount, physicalShardIds, overrides = {}) {
  const rows = [];
  for (let v = 0; v < virtualShardCount; v += 1) {
    const defaultPhysical = physicalShardIds[v % physicalShardIds.length];
    rows.push({
      virtualShardId: v,
      physicalShardId: defaultPhysical,
      status: 'ACTIVE',
      mappingVersion: 1,
      ...(overrides[v] || {}),
    });
  }
  return rows;
}

describe('Centralized Shard Router (Unit Tests)', () => {
  const logger = createLogger({ level: 'silent' });

  class FakePool {
    constructor(opts) {
      this.connectionString = opts.connectionString;
    }
    on() {}
    async end() {}
  }

  it('routes customer_id through virtual shard and registry cache to the correct pool', async () => {
    const manager = createPostgresManager({
      controlDatabaseUrl: 'postgres://ctrl:pw@localhost:55432/control',
      shards: [
        { shardId: 'shard_1', connectionString: 'postgres://s1:pw@localhost:55433/s1' },
        { shardId: 'shard_2', connectionString: 'postgres://s2:pw@localhost:55434/s2' },
      ],
      PoolClass: FakePool,
    });

    const mappings = buildMockMappings(64, ['shard_1', 'shard_2']);
    let fetchCount = 0;

    const router = createShardRouter({
      virtualShardCount: 64,
      cacheTtlMs: 30000,
      registryRepository: {
        async listAllMappings() {
          fetchCount += 1;
          return mappings;
        },
      },
      postgresManager: manager,
      logger,
    });

    // cust_1001 -> v64 = 7 (odd -> shard_2); cust_1002 -> v64 = 52 (even -> shard_1)
    assert.equal(router.getVirtualShardId('cust_1001'), 7);
    assert.equal(router.getVirtualShardId('cust_1002'), 52);

    const pool1001 = await router.getOrderShardPool('cust_1001');
    const pool1002 = await router.getOrderShardPool('cust_1002');

    assert.equal(pool1001, manager.getShardPool('shard_2'));
    assert.equal(pool1002, manager.getShardPool('shard_1'));
    assert.equal(fetchCount, 1);

    await manager.closeAll();
  });

  it('caches registry mappings and refreshes only after TTL expires', async () => {
    let now = 1000;
    let fetchCount = 0;
    let currentPhysicalForV7 = 'shard_1';

    const manager = createPostgresManager({
      controlDatabaseUrl: 'postgres://ctrl:pw@localhost:55432/control',
      shards: [
        { shardId: 'shard_1', connectionString: 'postgres://s1:pw@localhost:55433/s1' },
        { shardId: 'shard_2', connectionString: 'postgres://s2:pw@localhost:55434/s2' },
      ],
      PoolClass: FakePool,
    });

    const router = createShardRouter({
      virtualShardCount: 64,
      cacheTtlMs: 5000,
      nowFn: () => now,
      registryRepository: {
        async listAllMappings() {
          fetchCount += 1;
          return buildMockMappings(64, ['shard_1', 'shard_2'], {
            7: { physicalShardId: currentPhysicalForV7, mappingVersion: fetchCount },
          });
        },
      },
      postgresManager: manager,
      logger,
    });

    // Initial load at t=1000
    const first = await router.resolvePhysicalShard(7);
    assert.equal(first.physicalShardId, 'shard_1');
    assert.equal(fetchCount, 1);

    // Within TTL at t=4500 -> served from cache
    now = 4500;
    currentPhysicalForV7 = 'shard_2';
    const cached = await router.resolvePhysicalShard(7);
    assert.equal(cached.physicalShardId, 'shard_1');
    assert.equal(fetchCount, 1);

    // After TTL at t=6000 -> triggers refresh and picks up new mapping
    now = 6000;
    const refreshed = await router.resolvePhysicalShard(7);
    assert.equal(refreshed.physicalShardId, 'shard_2');
    assert.equal(refreshed.mappingVersion, 2);
    assert.equal(fetchCount, 2);

    await manager.closeAll();
  });

  it('handles unknown, INACTIVE, MIGRATING, READ_ONLY, and unconfigured shards explicitly', async () => {
    const manager = createPostgresManager({
      controlDatabaseUrl: 'postgres://ctrl:pw@localhost:55432/control',
      shards: [{ shardId: 'shard_1', connectionString: 'postgres://s1:pw@localhost:55433/s1' }],
      PoolClass: FakePool,
    });

    const router = createShardRouter({
      virtualShardCount: 8,
      cacheTtlMs: 10000,
      registryRepository: {
        async listAllMappings() {
          return [
            { virtualShardId: 0, physicalShardId: 'shard_1', status: 'ACTIVE', mappingVersion: 1 },
            { virtualShardId: 1, physicalShardId: 'shard_1', status: 'INACTIVE', mappingVersion: 1 },
            { virtualShardId: 2, physicalShardId: 'shard_1', status: 'MIGRATING', mappingVersion: 1 },
            { virtualShardId: 3, physicalShardId: 'shard_1', status: 'READ_ONLY', mappingVersion: 1 },
            { virtualShardId: 4, physicalShardId: 'shard_99', status: 'ACTIVE', mappingVersion: 1 },
            // virtualShardId 5 intentionally omitted (unknown)
          ];
        },
      },
      postgresManager: manager,
      logger,
    });

    await assert.rejects(() => router.resolvePhysicalShard(5), (err) => err.code === 'SHARD_NOT_FOUND');
    await assert.rejects(() => router.resolvePhysicalShard(1), (err) => err.code === 'SHARD_INACTIVE');
    await assert.rejects(() => router.resolvePhysicalShard(2), (err) => err.code === 'SHARD_MIGRATING');
    await assert.rejects(
      () => router.resolvePhysicalShard(3, { operation: 'write' }),
      (err) => err.code === 'SHARD_READ_ONLY'
    );

    const readOnlyAllowed = await router.resolvePhysicalShard(3, { operation: 'read' });
    assert.equal(readOnlyAllowed.physicalShardId, 'shard_1');

    // Unconfigured physical shard in pool manager
    const singleVirtualRouter = createShardRouter({
      virtualShardCount: 1,
      registryRepository: {
        async listAllMappings() {
          return [{ virtualShardId: 0, physicalShardId: 'shard_99', status: 'ACTIVE', mappingVersion: 1 }];
        },
      },
      postgresManager: manager,
      logger,
    });
    await assert.rejects(
      () => singleVirtualRouter.getOrderShardPool('cust_1001'),
      (err) => err.code === 'PHYSICAL_SHARD_UNAVAILABLE'
    );

    await manager.closeAll();
  });

  it('supports three physical shards and registry remapping without changing the customer hash', async () => {
    const manager = createPostgresManager({
      controlDatabaseUrl: 'postgres://ctrl:pw@localhost:55432/control',
      shards: [
        { shardId: 'shard_1', connectionString: 'postgres://s1:pw@localhost:55433/s1' },
        { shardId: 'shard_2', connectionString: 'postgres://s2:pw@localhost:55434/s2' },
        { shardId: 'shard_3', connectionString: 'postgres://s3:pw@localhost:55435/s3' },
      ],
      PoolClass: FakePool,
    });

    let overrideV7 = {};
    const router = createShardRouter({
      virtualShardCount: 64,
      cacheTtlMs: 30000,
      registryRepository: {
        async listAllMappings() {
          return buildMockMappings(64, ['shard_1', 'shard_2', 'shard_3'], overrideV7);
        },
      },
      postgresManager: manager,
      logger,
    });

    // cust_1001 -> v64 = 7; 7 % 3 = 1 -> shard_2
    assert.equal(router.getVirtualShardId('cust_1001'), 7);
    const beforePool = await router.getOrderShardPool('cust_1001');
    assert.equal(beforePool, manager.getShardPool('shard_2'));

    // Remap virtual shard 7 to shard_3 without changing customer hash
    overrideV7 = { 7: { physicalShardId: 'shard_3', mappingVersion: 2 } };
    await router.refreshCache();

    assert.equal(router.getVirtualShardId('cust_1001'), 7);
    const afterPool = await router.getOrderShardPool('cust_1001');
    assert.equal(afterPool, manager.getShardPool('shard_3'));

    await manager.closeAll();
  });
});
