const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { AppError } = require('../src/middlewares/errorHandler');
const { isPermanentImportError } = require('../src/modules/imports/importErrorClassifier');

describe('Import Error Classifier (Permanent vs. Transient)', () => {
  it('classifies CSV validation, missing GCS object, IAM, and config errors as permanent', () => {
    assert.equal(
      isPermanentImportError(new AppError('Empty CSV', { statusCode: 400, code: 'EMPTY_FILE' })),
      true
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Missing headers', { statusCode: 400, code: 'MISSING_CSV_HEADERS' })
      ),
      true
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Malformed CSV', { statusCode: 400, code: 'MALFORMED_CSV' })
      ),
      true
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Missing GCS object', { statusCode: 404, code: 'GCS_OBJECT_NOT_FOUND' })
      ),
      true
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Forbidden', { statusCode: 403, code: 'GCS_ACCESS_DENIED' })
      ),
      true
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Inactive shard', { statusCode: 503, code: 'SHARD_INACTIVE' })
      ),
      true
    );
    assert.equal(
      isPermanentImportError(Object.assign(new Error('invalid input syntax'), { code: '22P02' })),
      true
    );
  });

  it('classifies network resets, GCS 502s, shard migrating, and PG deadlocks/outages as transient', () => {
    assert.equal(
      isPermanentImportError(
        new AppError('GCS network glitch', { statusCode: 502, code: 'GCS_READ_FAILED' })
      ),
      false
    );
    assert.equal(
      isPermanentImportError(
        new AppError('Shard migrating', { statusCode: 503, code: 'SHARD_MIGRATING' })
      ),
      false
    );
    assert.equal(
      isPermanentImportError(Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' })),
      false
    );
    assert.equal(
      isPermanentImportError(Object.assign(new Error('deadlock detected'), { code: '40P01' })),
      false
    );
    assert.equal(
      isPermanentImportError(Object.assign(new Error('connection failure'), { code: '08006' })),
      false
    );
    assert.equal(isPermanentImportError(new Error('unexpected connection drop')), false);
  });
});
