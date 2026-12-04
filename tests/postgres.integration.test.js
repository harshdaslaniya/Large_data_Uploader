const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { loadEnv, requireDatabaseConfig } = require('../src/config/env');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');
const { runAllMigrations } = require('../src/infrastructure/postgres/migrator');

describe('PostgreSQL Live Connectivity & Migrations (Control + Shards)', () => {
  let manager;

  before(async () => {
    const config = loadEnv();
    const dbConfig = requireDatabaseConfig(config);
    manager = createPostgresManager(dbConfig);
    await runAllMigrations(manager);
  });

  after(async () => {
    if (manager) {
      await manager.closeAll();
    }
  });

  it('connects cleanly to the control database and all configured shard databases', async () => {
    const health = await manager.checkHealth();

    assert.equal(health.ok, true);
    assert.equal(health.control.ok, true);
    assert.equal(health.control.database, 'orders_control');

    const shardIds = manager.getShardIds();
    assert.ok(shardIds.length >= 2, 'Expected at least two configured shards in local Docker setup');

    for (const shardId of shardIds) {
      assert.equal(health.shards[shardId].ok, true);
      assert.ok(health.shards[shardId].database);
    }
  });

  it('creates control tables (imports, import_errors, shard_registry, schema_migrations)', async () => {
    const result = await manager.getControlPool().query(`
      SELECT table_name
      FROM information_schema.tables
      WHERE table_schema = 'public'
      ORDER BY table_name
    `);

    const tableNames = result.rows.map((row) => row.table_name);
    assert.ok(tableNames.includes('imports'));
    assert.ok(tableNames.includes('import_errors'));
    assert.ok(tableNames.includes('order_registry'));
    assert.ok(tableNames.includes('shard_registry'));
    assert.ok(tableNames.includes('schema_migrations'));
  });

  it('creates orders and schema_migrations tables on every shard database', async () => {
    for (const [shardId, pool] of manager.getAllShardPools()) {
      const result = await pool.query(`
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'public'
        ORDER BY table_name
      `);

      const tableNames = result.rows.map((row) => row.table_name);
      assert.ok(tableNames.includes('orders'), `Missing orders table on ${shardId}`);
      assert.ok(
        tableNames.includes('schema_migrations'),
        `Missing schema_migrations table on ${shardId}`
      );
    }
  });

  it('re-running migrations is idempotent (skips already-applied migrations)', async () => {
    const rerun = await runAllMigrations(manager);

    assert.equal(rerun.control.applied.length, 0);
    assert.ok(rerun.control.skipped.includes('001_init_control_schema.sql'));

    for (const shardResult of rerun.shards) {
      assert.equal(shardResult.applied.length, 0);
      assert.ok(shardResult.skipped.includes('001_init_orders_schema.sql'));
    }
  });

  it('enforces uniqueness on import_errors(import_id, row_number) and preserves single retry_count column', async () => {
    const crypto = require('crypto');
    const controlPool = manager.getControlPool();

    const indexRes = await controlPool.query(`
      SELECT indexname, indexdef
      FROM pg_indexes
      WHERE schemaname = 'public' AND tablename = 'import_errors'
    `);
    assert.ok(
      indexRes.rows.some(
        (r) =>
          r.indexname === 'uq_import_errors_import_row' &&
          /CREATE UNIQUE INDEX/i.test(r.indexdef)
      )
    );

    const colRes = await controlPool.query(`
      SELECT column_name
      FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'imports'
    `);
    const importCols = colRes.rows.map((r) => r.column_name);
    assert.ok(importCols.includes('retry_count'));
    assert.ok(importCols.includes('queued_at'));
    assert.ok(importCols.includes('last_attempt_at'));

    const importId = crypto.randomUUID();
    await controlPool.query(
      `
        INSERT INTO imports (id, original_filename, gcs_bucket, gcs_object_name, status)
        VALUES ($1, 'mig006.csv', 'bucket', 'imports/mig006.csv', 'QUEUED')
      `,
      [importId]
    );

    try {
      await controlPool.query(
        `
          INSERT INTO import_errors (import_id, row_number, error_code, error_message)
          VALUES ($1, 3, 'INVALID_ORDER_DATE', 'bad date')
        `,
        [importId]
      );

      await assert.rejects(
        () =>
          controlPool.query(
            `
              INSERT INTO import_errors (import_id, row_number, error_code, error_message)
              VALUES ($1, 3, 'INVALID_ORDER_DATE', 'duplicate row error')
            `,
            [importId]
          ),
        (err) => err.code === '23505'
      );
    } finally {
      await controlPool.query('DELETE FROM imports WHERE id = $1', [importId]);
    }
  });
});
