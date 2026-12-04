const { EventEmitter } = require('events');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { parseEnv, requireQueueConfig } = require('../src/config/env');
const { createLogger } = require('../src/utils/logger');
const {
  sanitizeRedisMetadata,
  createRedisConnection,
  closeRedisConnection,
} = require('../src/infrastructure/queue/redisConnection');
const {
  IMPORT_JOB_NAME,
  createImportQueue,
} = require('../src/infrastructure/queue/importQueue');

describe('Redis Connection & BullMQ Queue Infrastructure (Unit Tests)', () => {
  const logger = createLogger({ level: 'silent' });

  it('validates Redis and BullMQ environment variables with sensible defaults', () => {
    const defaults = requireQueueConfig(parseEnv({}));
    assert.deepEqual(defaults, {
      redisUrl: 'redis://localhost:6379',
      queueName: 'order-imports',
      jobAttempts: 4,
      jobBackoffMs: 2000,
      workerConcurrency: 2,
    });

    const custom = requireQueueConfig(
      parseEnv({
        REDIS_URL: 'rediss://user:pass@redis.example.com:6380/2',
        IMPORT_QUEUE_NAME: 'custom-imports',
        IMPORT_JOB_ATTEMPTS: '6',
        IMPORT_JOB_BACKOFF_MS: '1500',
        WORKER_CONCURRENCY: '4',
      })
    );
    assert.equal(custom.queueName, 'custom-imports');
    assert.equal(custom.jobAttempts, 6);
    assert.equal(custom.jobBackoffMs, 1500);
    assert.equal(custom.workerConcurrency, 4);

    assert.throws(
      () => parseEnv({ REDIS_URL: 'http://not-redis:6379' }),
      /Invalid environment configuration/
    );
    assert.throws(
      () => parseEnv({ IMPORT_JOB_ATTEMPTS: '0' }),
      /Invalid environment configuration/
    );
  });

  it('sanitizes Redis URL metadata without exposing passwords or usernames', () => {
    const safe = sanitizeRedisMetadata('rediss://default:superSecretPass@cache.internal:6380/3');
    assert.deepEqual(safe, {
      host: 'cache.internal',
      port: 6380,
      db: 3,
      tls: true,
    });
    assert.equal(JSON.stringify(safe).includes('superSecretPass'), false);
    assert.equal(JSON.stringify(safe).includes('default'), false);
  });

  it('creates an ioredis client with maxRetriesPerRequest: null and closes gracefully', async () => {
    const constructed = [];
    let quitCalled = false;

    class FakeRedis extends EventEmitter {
      constructor(url, options) {
        super();
        this.url = url;
        this.options = options;
        this.status = 'ready';
        constructed.push({ url, options });
      }
      async quit() {
        quitCalled = true;
        this.status = 'end';
      }
      disconnect() {}
    }

    const client = createRedisConnection({
      redisUrl: 'redis://localhost:6379',
      logger,
      RedisClass: FakeRedis,
    });

    assert.equal(constructed.length, 1);
    assert.equal(constructed[0].options.maxRetriesPerRequest, null);
    assert.equal(constructed[0].options.enableReadyCheck, true);

    await closeRedisConnection(client);
    assert.equal(quitCalled, true);
  });

  it('creates BullMQ Queue with stable jobId (importId) and exponential backoff options', async () => {
    const queueInitCalls = [];
    const addedJobs = [];
    let queueClosed = false;
    let redisQuit = false;

    class FakeQueue {
      constructor(name, opts) {
        queueInitCalls.push({ name, opts });
      }
      async add(jobName, payload, opts) {
        addedJobs.push({ jobName, payload, opts });
        return { id: opts.jobId, name: jobName, data: payload, opts };
      }
      async close() {
        queueClosed = true;
      }
    }

    const fakeConnection = {
      status: 'ready',
      async quit() {
        redisQuit = true;
      },
    };

    const importQueue = createImportQueue({
      queueName: 'order-imports',
      connection: fakeConnection,
      ownsConnection: true,
      jobAttempts: 5,
      jobBackoffMs: 2500,
      logger,
      QueueClass: FakeQueue,
    });

    assert.equal(queueInitCalls.length, 1);
    assert.equal(queueInitCalls[0].name, 'order-imports');
    assert.deepEqual(queueInitCalls[0].opts.defaultJobOptions.backoff, {
      type: 'exponential',
      delay: 2500,
    });

    const importId = '550e8400-e29b-41d4-a716-446655440099';
    const enqueued = await importQueue.enqueueImportJob({
      importId,
      gcsBucket: 'orders-bucket',
      gcsObjectPath: `imports/${importId}/orders.csv`,
      originalFilename: 'orders.csv',
      uploadedByUserId: '11111111-1111-4111-8111-111111111111',
    });

    assert.equal(addedJobs.length, 1);
    assert.equal(addedJobs[0].jobName, IMPORT_JOB_NAME);
    assert.equal(addedJobs[0].opts.jobId, importId);
    assert.equal(addedJobs[0].opts.attempts, 5);
    assert.deepEqual(addedJobs[0].opts.backoff, {
      type: 'exponential',
      delay: 2500,
    });
    assert.equal(enqueued.jobId, importId);

    await importQueue.close();
    assert.equal(queueClosed, true);
    assert.equal(redisQuit, true);
  });
});
