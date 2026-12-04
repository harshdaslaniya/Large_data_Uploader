const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { parseEnv } = require('../src/config/env');

describe('Environment validation (parseEnv)', () => {
  it('applies safe defaults when optional variables are omitted', () => {
    const config = parseEnv({});

    assert.equal(config.NODE_ENV, 'development');
    assert.equal(config.PORT, 3000);
    assert.equal(config.LOG_LEVEL, 'info');
    assert.equal(config.SERVICE_NAME, 'order-import-service');
    assert.equal(config.VIRTUAL_SHARD_COUNT, 64);
    assert.equal(config.BATCH_SIZE, 500);
  });

  it('coerces valid string environment values to typed configuration', () => {
    const config = parseEnv({
      NODE_ENV: 'production',
      PORT: '8080',
      LOG_LEVEL: 'warn',
      SERVICE_NAME: 'orders-api',
      VIRTUAL_SHARD_COUNT: '128',
      BATCH_SIZE: '1000',
      GCP_PROJECT_ID: 'demo-project',
      GCS_BUCKET_NAME: 'demo-bucket',
    });

    assert.equal(config.NODE_ENV, 'production');
    assert.equal(config.PORT, 8080);
    assert.equal(config.LOG_LEVEL, 'warn');
    assert.equal(config.SERVICE_NAME, 'orders-api');
    assert.equal(config.VIRTUAL_SHARD_COUNT, 128);
    assert.equal(config.BATCH_SIZE, 1000);
    assert.equal(config.GCP_PROJECT_ID, 'demo-project');
    assert.equal(config.GCS_BUCKET_NAME, 'demo-bucket');
  });

  it('treats blank optional strings as undefined and falls back to defaults', () => {
    const config = parseEnv({
      PORT: '   ',
      GCP_PROJECT_ID: '',
    });

    assert.equal(config.PORT, 3000);
    assert.equal(config.GCP_PROJECT_ID, undefined);
  });

  it('throws a descriptive error on invalid PORT or NODE_ENV', () => {
    assert.throws(
      () => parseEnv({ PORT: 'not-a-port', NODE_ENV: 'staging' }),
      /Invalid environment configuration/
    );
  });
});
