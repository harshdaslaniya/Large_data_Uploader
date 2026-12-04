const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { parseEnv, parseShardUrls, requireDatabaseConfig } = require('../src/config/env');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');

describe('PostgreSQL Config & Pool Manager', () => {
  it('parses SHARD_URLS for an arbitrary number of physical shards (e.g. 3 shards)', () => {
    const shards = parseShardUrls(
      'shard_1=postgres://u1:p1@localhost:5433/db1, shard_2=postgres://u2:p2@localhost:5434/db2, shard_3=postgres://u3:p3@localhost:5435/db3'
    );

    assert.equal(shards.length, 3);
    assert.deepEqual(
      shards.map((s) => s.shardId),
      ['shard_1', 'shard_2', 'shard_3']
    );
  });

  it('rejects duplicate shard IDs or malformed SHARD_URLS', () => {
    assert.throws(
      () =>
        parseShardUrls(
          'shard_1=postgres://u1:p1@localhost:5433/db1,shard_1=postgres://u2:p2@localhost:5434/db2'
        ),
      /Duplicate physical shard ID/
    );
    assert.throws(() => parseShardUrls('invalid-entry-without-equals'), /Expected "<shardId>=<postgresUrl>"/);
    assert.throws(() => parseShardUrls('shard_1=http://not-postgres:5432/db'), /Invalid PostgreSQL URL/);
  });

  it('requires CONTROL_DATABASE_URL and SHARD_URLS when database config is requested', () => {
    const configMissing = parseEnv({});
    assert.throws(() => requireDatabaseConfig(configMissing), /CONTROL_DATABASE_URL/);

    const configValid = parseEnv({
      CONTROL_DATABASE_URL: 'postgres://ctrl:pw@localhost:5432/orders_control',
      SHARD_URLS: 'shard_a=postgres://s1:pw@localhost:5433/s1',
      PG_POOL_MAX: '15',
    });

    const dbConfig = requireDatabaseConfig(configValid);
    assert.equal(dbConfig.shards.length, 1);
    assert.equal(dbConfig.poolConfig.max, 15);
  });

  it('manages pools dynamically for N configured shards without hardcoding two shards', async () => {
    const createdOptions = [];
    class FakePool {
      constructor(opts) {
        this.opts = opts;
        createdOptions.push(opts);
      }
      on() {}
      async query() {
        return { rows: [{ ok: 1, database_name: 'fake' }] };
      }
      async end() {}
    }

    const manager = createPostgresManager({
      controlDatabaseUrl: 'postgres://ctrl:pw@localhost:5432/control',
      shards: [
        { shardId: 'shard_alpha', connectionString: 'postgres://a:pw@localhost:5433/a' },
        { shardId: 'shard_beta', connectionString: 'postgres://b:pw@localhost:5434/b' },
        { shardId: 'shard_gamma', connectionString: 'postgres://c:pw@localhost:5435/c' },
      ],
      PoolClass: FakePool,
    });

    assert.equal(createdOptions.length, 4);
    assert.deepEqual(manager.getShardIds(), ['shard_alpha', 'shard_beta', 'shard_gamma']);
    assert.ok(manager.getControlPool());
    assert.ok(manager.getShardPool('shard_gamma'));
    assert.throws(() => manager.getShardPool('shard_unknown'), /Unknown physical shard ID/);

    const health = await manager.checkHealth();
    assert.equal(health.ok, true);
    assert.equal(Object.keys(health.shards).length, 3);

    await manager.closeAll();
  });
});
