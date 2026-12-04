const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const request = require('supertest');
const { parseEnv } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const { createApp } = require('../src/app');

describe('HTTP Foundation & Health Endpoint', () => {
  const config = parseEnv({
    NODE_ENV: 'test',
    LOG_LEVEL: 'silent',
    SERVICE_NAME: 'order-import-service-test',
  });
  const logger = createLogger({
    level: 'silent',
    service: config.SERVICE_NAME,
    environment: config.NODE_ENV,
  });
  const app = createApp({ config, logger });

  it('GET /health returns 200 OK with service metadata', async () => {
    const response = await request(app).get('/health');

    assert.equal(response.status, 200);
    assert.equal(response.body.status, 'ok');
    assert.equal(response.body.service, 'order-import-service-test');
    assert.equal(response.body.environment, 'test');
    assert.equal(typeof response.body.uptimeSeconds, 'number');
    assert.ok(Date.parse(response.body.timestamp) > 0);
    assert.ok(response.headers['x-request-id']);
    assert.equal(response.headers['x-powered-by'], undefined);
  });

  it('returns structured JSON 404 for unknown routes', async () => {
    const response = await request(app).get('/does-not-exist');

    assert.equal(response.status, 404);
    assert.equal(response.body.error.code, 'NOT_FOUND');
    assert.match(response.body.error.message, /GET \/does-not-exist/);
    assert.ok(response.body.error.requestId);
  });
});
