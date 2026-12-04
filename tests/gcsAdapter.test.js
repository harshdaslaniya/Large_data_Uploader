const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { Readable, Writable } = require('stream');
const { parseEnv, requireGcsConfig } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const {
  sanitizeFilename,
  buildObjectName,
  createGcsStorageAdapter,
} = require('../src/infrastructure/gcs/gcsAdapter');

describe('GCS Storage Adapter (Mocked Unit Tests)', () => {
  const logger = createLogger({ level: 'silent' });

  it('requires GCP_PROJECT_ID and GCS_BUCKET_NAME via requireGcsConfig', () => {
    assert.throws(() => requireGcsConfig(parseEnv({})), /GCP_PROJECT_ID/);
    assert.throws(
      () => requireGcsConfig(parseEnv({ GCP_PROJECT_ID: 'proj-1' })),
      /GCS_BUCKET_NAME/
    );

    const gcsConfig = requireGcsConfig(
      parseEnv({ GCP_PROJECT_ID: 'proj-1', GCS_BUCKET_NAME: 'bucket-1' })
    );
    assert.deepEqual(gcsConfig, { projectId: 'proj-1', bucketName: 'bucket-1' });
  });

  it('sanitizes filenames and builds imports/{importId}/{timestamp}-{filename} paths', () => {
    assert.equal(sanitizeFilename('../../etc/passwd'), 'passwd');
    assert.equal(sanitizeFilename('C:\\temp\\my orders (1).csv'), 'my_orders__1_.csv');

    const objectName = buildObjectName({
      importId: 'imp-123',
      filename: '../orders.csv',
      timestamp: '2026-12-03T14-35-00-000Z',
    });
    assert.equal(objectName, 'imports/imp-123/2026-12-03T14-35-00-000Z-orders.csv');
  });

  it('initializes Storage with ADC only (projectId, no keyFilename) and streams upload metadata', async () => {
    const capturedStorageArgs = [];
    const capturedWriteOptions = [];
    const uploadedChunks = [];

    class FakeStorage {
      constructor(opts) {
        capturedStorageArgs.push(opts);
      }
      bucket(name) {
        assert.equal(name, 'test-bucket');
        return {
          file: (objectName) => {
            const fakeFile = {
              metadata: { generation: '123456789' },
              createWriteStream(opts) {
                capturedWriteOptions.push({ objectName, opts });
                return new Writable({
                  write(chunk, _enc, cb) {
                    uploadedChunks.push(chunk);
                    cb();
                  },
                });
              },
            };
            return fakeFile;
          },
        };
      }
    }

    const adapter = createGcsStorageAdapter({
      projectId: 'test-project',
      bucketName: 'test-bucket',
      logger,
      StorageClass: FakeStorage,
    });

    const csvPayload = 'order_id,customer_id,order_date,order_amount,status\no1,c1,2026-12-01T00:00:00Z,10.50,PAID\n';
    const result = await adapter.uploadStream({
      importId: 'imp-001',
      filename: 'orders.csv',
      contentType: 'text/csv',
      stream: Readable.from([Buffer.from(csvPayload)]),
      metadata: { uploaded_by: 'admin-1', batch_attempt: 1 },
      timestamp: '1700000000000',
    });

    assert.deepEqual(capturedStorageArgs, [{ projectId: 'test-project' }]);
    assert.equal(capturedWriteOptions.length, 1);
    assert.equal(
      capturedWriteOptions[0].objectName,
      'imports/imp-001/1700000000000-orders.csv'
    );
    assert.equal(capturedWriteOptions[0].opts.contentType, 'text/csv');
    assert.equal(capturedWriteOptions[0].opts.resumable, false);

    assert.equal(Buffer.concat(uploadedChunks).toString('utf8'), csvPayload);
    assert.equal(result.bucket, 'test-bucket');
    assert.equal(result.objectName, 'imports/imp-001/1700000000000-orders.csv');
    assert.equal(result.gcsUri, 'gs://test-bucket/imports/imp-001/1700000000000-orders.csv');
    assert.equal(result.bytesUploaded, Buffer.byteLength(csvPayload));
    assert.equal(result.generation, '123456789');
    assert.equal(result.metadata.uploaded_by, 'admin-1');
    assert.equal(result.metadata.batch_attempt, '1');
  });

  it('destroys streams and throws GCS_UPLOAD_FAILED when GCS write stream errors', async () => {
    let writeStreamRef;

    class FailingWriteStorage {
      bucket() {
        return {
          file() {
            return {
              createWriteStream() {
                writeStreamRef = new Writable({
                  write(_chunk, _enc, cb) {
                    cb(new Error('Permission denied by IAM'));
                  },
                });
                return writeStreamRef;
              },
            };
          },
        };
      }
    }

    const adapter = createGcsStorageAdapter({
      projectId: 'test-project',
      bucketName: 'test-bucket',
      logger,
      StorageClass: FailingWriteStorage,
    });

    const sourceStream = new Readable({
      read() {
        this.push(Buffer.from('row1\n'));
      },
    });

    await assert.rejects(
      () =>
        adapter.uploadStream({
          importId: 'imp-fail-write',
          filename: 'orders.csv',
          stream: sourceStream,
        }),
      (err) => err.code === 'GCS_UPLOAD_FAILED' && err.statusCode === 502
    );

    assert.equal(sourceStream.destroyed, true);
    assert.equal(writeStreamRef.destroyed, true);
  });

  it('destroys write stream and wraps error when source readable stream fails', async () => {
    let writeStreamRef;

    class RecordingStorage {
      bucket() {
        return {
          file() {
            return {
              createWriteStream() {
                writeStreamRef = new Writable({
                  write(_chunk, _enc, cb) {
                    cb();
                  },
                });
                return writeStreamRef;
              },
            };
          },
        };
      }
    }

    const adapter = createGcsStorageAdapter({
      projectId: 'test-project',
      bucketName: 'test-bucket',
      logger,
      StorageClass: RecordingStorage,
    });

    const failingSource = new Readable({
      read() {
        this.destroy(new Error('Disk read aborted'));
      },
    });

    await assert.rejects(
      () =>
        adapter.uploadStream({
          importId: 'imp-fail-read',
          filename: 'orders.csv',
          stream: failingSource,
        }),
      (err) => err.code === 'GCS_UPLOAD_FAILED' && /Disk read aborted/.test(err.message)
    );

    assert.equal(writeStreamRef.destroyed, true);
  });

  it('streams object bytes via createReadStream without buffering in memory', async () => {
    const csvPayload = 'order_id,customer_id,order_date,order_amount,status\no1,c1,2026-12-01T00:00:00Z,10.00,PAID\n';

    class FakeReadStorage {
      bucket(name) {
        assert.equal(name, 'test-bucket');
        return {
          file(objectName) {
            assert.equal(objectName, 'imports/imp-1/orders.csv');
            return {
              createReadStream() {
                return Readable.from([Buffer.from(csvPayload.slice(0, 20)), Buffer.from(csvPayload.slice(20))]);
              },
            };
          },
        };
      }
    }

    const adapter = createGcsStorageAdapter({
      projectId: 'test-project',
      bucketName: 'test-bucket',
      logger,
      StorageClass: FakeReadStorage,
    });

    const readStream = adapter.createReadStream({ objectName: 'imports/imp-1/orders.csv' });
    const chunks = [];
    for await (const chunk of readStream) {
      chunks.push(chunk);
    }

    assert.equal(Buffer.concat(chunks).toString('utf8'), csvPayload);
  });

  it('maps missing object, forbidden IAM, and read stream failures cleanly in createReadStream', async () => {
    function makeFailingReadAdapter(errFactory) {
      class FailingReadStorage {
        bucket() {
          return {
            file() {
              return {
                createReadStream() {
                  return new Readable({
                    read() {
                      this.destroy(errFactory());
                    },
                  });
                },
              };
            },
          };
        }
      }

      return createGcsStorageAdapter({
        projectId: 'test-project',
        bucketName: 'test-bucket',
        logger,
        StorageClass: FailingReadStorage,
      });
    }

    const notFoundAdapter = makeFailingReadAdapter(() =>
      Object.assign(new Error('No such object: imports/missing.csv'), { code: 404 })
    );
    await assert.rejects(
      async () => {
        for await (const _chunk of notFoundAdapter.createReadStream({ objectName: 'imports/missing.csv' })) {
          // no-op
        }
      },
      (err) => err.code === 'GCS_OBJECT_NOT_FOUND' && err.statusCode === 404
    );

    const forbiddenAdapter = makeFailingReadAdapter(() =>
      Object.assign(new Error('Caller does not have storage.objects.get access'), { code: 403 })
    );
    await assert.rejects(
      async () => {
        for await (const _chunk of forbiddenAdapter.createReadStream({ objectName: 'imports/secret.csv' })) {
          // no-op
        }
      },
      (err) => err.code === 'GCS_ACCESS_DENIED' && err.statusCode === 403
    );

    const networkAdapter = makeFailingReadAdapter(() => new Error('Socket reset'));
    await assert.rejects(
      async () => {
        for await (const _chunk of networkAdapter.createReadStream({ objectName: 'imports/net.csv' })) {
          // no-op
        }
      },
      (err) => err.code === 'GCS_READ_FAILED' && err.statusCode === 502
    );
  });
});
