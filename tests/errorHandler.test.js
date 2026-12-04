const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { AppError, createErrorHandler } = require('../src/middlewares/errorHandler');
const { createLogger } = require('../src/utils/logger');

function createMockRes() {
  return {
    statusCode: 200,
    body: null,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(payload) {
      this.body = payload;
      return this;
    },
  };
}

describe('Centralized Error Handler', () => {
  const logger = createLogger({ level: 'silent' });

  it('returns operational AppError status, code, and message', () => {
    const handler = createErrorHandler(logger, 'production');
    const req = { id: 'req-123', method: 'POST', originalUrl: '/upload-orders', log: logger };
    const res = createMockRes();
    const err = new AppError('Invalid file type', { statusCode: 400, code: 'INVALID_FILE' });

    handler(err, req, res, () => {});

    assert.equal(res.statusCode, 400);
    assert.deepEqual(res.body, {
      error: {
        code: 'INVALID_FILE',
        message: 'Invalid file type',
        requestId: 'req-123',
      },
    });
  });

  it('hides internal 500 error details in production mode', () => {
    const handler = createErrorHandler(logger, 'production');
    const req = { id: 'req-456', method: 'GET', originalUrl: '/health', log: logger };
    const res = createMockRes();

    handler(new Error('sensitive db connection detail'), req, res, () => {});

    assert.equal(res.statusCode, 500);
    assert.equal(res.body.error.code, 'INTERNAL_ERROR');
    assert.equal(res.body.error.message, 'An unexpected internal error occurred');
    assert.equal(res.body.error.requestId, 'req-456');
  });

  it('exposes 500 error message in development mode for debugging', () => {
    const handler = createErrorHandler(logger, 'development');
    const req = { id: 'req-789', method: 'GET', originalUrl: '/health', log: logger };
    const res = createMockRes();

    handler(new Error('local debug failure'), req, res, () => {});

    assert.equal(res.statusCode, 500);
    assert.equal(res.body.error.message, 'local debug failure');
  });
});
