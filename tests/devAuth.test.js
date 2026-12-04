const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const { parseEnv, requireDevAuthConfig } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const { createApp } = require('../src/app');
const { createDevAuthMiddleware, tokensMatch } = require('../src/middlewares/devAuth');

describe('Development-Only Bearer Auth Middleware (Unit)', () => {
  const logger = createLogger({ level: 'silent' });
  const demoUserId = '11111111-1111-4111-8111-111111111111';
  const expectedToken = 'unit-test-dev-token-12345';

  it('refuses to enable dev auth in production', () => {
    const prodConfig = parseEnv({
      NODE_ENV: 'production',
      DEV_AUTH_TOKEN: expectedToken,
      DEV_AUTH_USER_ID: demoUserId,
    });

    assert.throws(() => requireDevAuthConfig(prodConfig), /cannot be enabled when NODE_ENV=production/);
    assert.throws(
      () =>
        createDevAuthMiddleware({
          expectedToken,
          demoUserId,
          userRepository: { async findActiveUserById() { return null; } },
          nodeEnv: 'production',
        }),
      /cannot be enabled in production/
    );
  });

  it('validates constant-time token comparison across matching and differing lengths', () => {
    assert.equal(tokensMatch('abc123', 'abc123'), true);
    assert.equal(tokensMatch('abc124', 'abc123'), false);
    assert.equal(tokensMatch('short', 'much-longer-token'), false);
  });

  it('returns 401 when Authorization header is missing, malformed, or token is invalid', async () => {
    const config = parseEnv({ NODE_ENV: 'test', LOG_LEVEL: 'silent' });
    const devAuthMiddleware = createDevAuthMiddleware({
      expectedToken,
      demoUserId,
      nodeEnv: 'test',
      userRepository: {
        async findActiveUserById() {
          throw new Error('Should not query DB on invalid token');
        },
      },
    });
    const app = createApp({ config, logger, devAuthMiddleware });

    const missing = await request(app).get('/dev/me');
    assert.equal(missing.status, 401);
    assert.equal(missing.body.error.code, 'UNAUTHORIZED');

    const basicScheme = await request(app)
      .get('/dev/me')
      .set('Authorization', `Basic ${expectedToken}`);
    assert.equal(basicScheme.status, 401);

    const wrongToken = await request(app)
      .get('/dev/me')
      .set('Authorization', 'Bearer wrong-token');
    assert.equal(wrongToken.status, 401);
  });

  it('returns 401 when user does not exist or is inactive in control database', async () => {
    const config = parseEnv({ NODE_ENV: 'test', LOG_LEVEL: 'silent' });
    const devAuthMiddleware = createDevAuthMiddleware({
      expectedToken,
      demoUserId,
      nodeEnv: 'test',
      userRepository: {
        async findActiveUserById() {
          return null;
        },
      },
    });
    const app = createApp({ config, logger, devAuthMiddleware });

    const res = await request(app)
      .get('/dev/me')
      .set('Authorization', `Bearer ${expectedToken}`);

    assert.equal(res.status, 401);
    assert.equal(res.body.error.code, 'UNAUTHORIZED');
  });

  it('attaches authenticated active user to req.user on valid Bearer token', async () => {
    const config = parseEnv({ NODE_ENV: 'test', LOG_LEVEL: 'silent' });
    const devAuthMiddleware = createDevAuthMiddleware({
      expectedToken,
      demoUserId,
      nodeEnv: 'test',
      userRepository: {
        async findActiveUserById(id) {
          assert.equal(id, demoUserId);
          return {
            id: demoUserId,
            name: 'Demo Admin',
            email: 'dev-admin@example.local',
            role: 'ADMIN',
            isActive: true,
          };
        },
      },
    });
    const app = createApp({ config, logger, devAuthMiddleware });

    const res = await request(app)
      .get('/dev/me')
      .set('Authorization', `Bearer ${expectedToken}`);

    assert.equal(res.status, 200);
    assert.deepEqual(res.body.user, {
      id: demoUserId,
      name: 'Demo Admin',
      email: 'dev-admin@example.local',
      role: 'ADMIN',
      isActive: true,
      authMode: 'dev-only',
    });
  });
});
