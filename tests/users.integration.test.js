const crypto = require('crypto');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const { loadEnv, requireDatabaseConfig, requireDevAuthConfig } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const { createApp } = require('../src/app');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');
const { runAllMigrations } = require('../src/infrastructure/postgres/migrator');
const { createUserRepository } = require('../src/modules/users/userRepository');
const { createDevAuthMiddleware } = require('../src/middlewares/devAuth');

describe('Control DB Users, Dev Seed & Auth Integration', () => {
  let config;
  let devAuthConfig;
  let manager;
  let userRepository;
  let app;
  const cleanupUserIds = [];

  before(async () => {
    config = loadEnv();
    const dbConfig = requireDatabaseConfig(config);
    devAuthConfig = requireDevAuthConfig(config);
    manager = createPostgresManager(dbConfig);
    await runAllMigrations(manager);

    userRepository = createUserRepository(manager.getControlPool());
    const logger = createLogger({ level: 'silent' });
    const devAuthMiddleware = createDevAuthMiddleware({
      expectedToken: devAuthConfig.token,
      demoUserId: devAuthConfig.userId,
      userRepository,
      nodeEnv: 'test',
    });

    app = createApp({ config, logger, devAuthMiddleware });
  });

  after(async () => {
    if (manager && cleanupUserIds.length > 0) {
      await manager.getControlPool().query('DELETE FROM users WHERE id = ANY($1::uuid[])', [
        cleanupUserIds,
      ]);
    }
    if (manager) {
      await manager.closeAll();
    }
  });

  it('creates users table via migration 002_add_users_table.sql', async () => {
    const result = await manager.getControlPool().query(`
      SELECT column_name
      FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name = 'users'
      ORDER BY ordinal_position
    `);

    const columns = result.rows.map((r) => r.column_name);
    assert.deepEqual(columns, [
      'id',
      'name',
      'email',
      'role',
      'is_active',
      'created_at',
      'updated_at',
    ]);
  });

  it('seeds the demo admin user idempotently across repeated executions', async () => {
    const first = await userRepository.seedDevAdminUser({
      id: devAuthConfig.userId,
      name: devAuthConfig.userName,
      email: devAuthConfig.userEmail,
    });
    const second = await userRepository.seedDevAdminUser({
      id: devAuthConfig.userId,
      name: devAuthConfig.userName,
      email: devAuthConfig.userEmail,
    });

    assert.equal(first.user.id, devAuthConfig.userId);
    assert.equal(first.user.role, 'ADMIN');
    assert.equal(first.user.isActive, true);
    assert.equal(second.created, false);
    assert.equal(second.user.id, devAuthConfig.userId);
  });

  it('authenticates seeded active admin user via GET /dev/me against live control DB', async () => {
    const res = await request(app)
      .get('/dev/me')
      .set('Authorization', `Bearer ${devAuthConfig.token}`);

    assert.equal(res.status, 200);
    assert.equal(res.body.user.id, devAuthConfig.userId);
    assert.equal(res.body.user.role, 'ADMIN');
    assert.equal(res.body.user.isActive, true);
    assert.equal(res.body.user.authMode, 'dev-only');
  });

  it('rejects inactive database users with 401 Unauthorized', async () => {
    const inactiveUserId = crypto.randomUUID();
    cleanupUserIds.push(inactiveUserId);

    await manager.getControlPool().query(
      `
        INSERT INTO users (id, name, email, role, is_active)
        VALUES ($1, 'Inactive User', $2, 'USER', FALSE)
      `,
      [inactiveUserId, `inactive-${inactiveUserId}@example.local`]
    );

    const logger = createLogger({ level: 'silent' });
    const inactiveAuth = createDevAuthMiddleware({
      expectedToken: 'inactive-test-token',
      demoUserId: inactiveUserId,
      userRepository,
      nodeEnv: 'test',
    });
    const testApp = createApp({ config, logger, devAuthMiddleware: inactiveAuth });

    const res = await request(testApp)
      .get('/dev/me')
      .set('Authorization', 'Bearer inactive-test-token');

    assert.equal(res.status, 401);
    assert.equal(res.body.error.code, 'UNAUTHORIZED');
  });
});
