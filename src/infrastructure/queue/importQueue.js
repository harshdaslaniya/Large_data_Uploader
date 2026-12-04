const { Queue } = require('bullmq');
const { closeRedisConnection } = require('./redisConnection');

const IMPORT_JOB_NAME = 'process-order-import';

/**
 * Create a BullMQ Queue wrapper for asynchronous order import jobs.
 *
 * Uses `importId` as BullMQ's stable `jobId` so duplicate enqueue attempts for the same
 * import are deduplicated by BullMQ while active/waiting, and configures exponential backoff
 * retries for transient failures.
 *
 * @param {{
 *   queueName?: string,
 *   connection: import('ioredis').Redis | object,
 *   ownsConnection?: boolean,
 *   jobAttempts?: number,
 *   jobBackoffMs?: number,
 *   logger?: import('pino').Logger,
 *   QueueClass?: typeof Queue
 * }} options
 */
function createImportQueue({
  queueName = 'order-imports',
  connection,
  ownsConnection = false,
  jobAttempts = 4,
  jobBackoffMs = 2000,
  logger,
  QueueClass = Queue,
}) {
  if (!queueName || typeof queueName !== 'string' || queueName.trim() === '') {
    throw new Error('queueName is required');
  }
  if (!connection) {
    throw new Error('Redis connection is required to create import queue');
  }
  if (!Number.isInteger(jobAttempts) || jobAttempts < 1) {
    throw new Error('jobAttempts must be a positive integer');
  }
  if (!Number.isInteger(jobBackoffMs) || jobBackoffMs < 1) {
    throw new Error('jobBackoffMs must be a positive integer');
  }

  const cleanQueueName = queueName.trim();
  const defaultJobOptions = Object.freeze({
    attempts: jobAttempts,
    backoff: Object.freeze({
      type: 'exponential',
      delay: jobBackoffMs,
    }),
    removeOnComplete: Object.freeze({ count: 1000 }),
    removeOnFail: Object.freeze({ count: 5000 }),
  });

  const queue = new QueueClass(cleanQueueName, {
    connection,
    defaultJobOptions,
  });

  return {
    queueName: cleanQueueName,
    defaultJobOptions,

    /**
     * Enqueue an uploaded CSV import for background processing.
     * @param {{
     *   importId: string,
     *   gcsBucket: string,
     *   gcsObjectPath: string,
     *   originalFilename?: string,
     *   contentType?: string,
     *   uploadedByUserId?: string | null
     * }} params
     */
    async enqueueImportJob({
      importId,
      gcsBucket,
      gcsObjectPath,
      originalFilename,
      contentType = 'text/csv',
      uploadedByUserId = null,
    }) {
      if (!importId || typeof importId !== 'string' || importId.trim() === '') {
        throw new Error('importId is required to enqueue an import job');
      }
      if (!gcsBucket || !gcsObjectPath) {
        throw new Error('gcsBucket and gcsObjectPath are required to enqueue an import job');
      }

      const cleanImportId = importId.trim();
      const jobOptions = {
        jobId: cleanImportId,
        attempts: jobAttempts,
        backoff: {
          type: 'exponential',
          delay: jobBackoffMs,
        },
      };

      const job = await queue.add(
        IMPORT_JOB_NAME,
        {
          importId: cleanImportId,
          gcsBucket,
          gcsObjectPath,
          originalFilename: originalFilename || null,
          contentType,
          uploadedByUserId,
        },
        jobOptions
      );

      if (logger) {
        logger.info(
          {
            importId: cleanImportId,
            queueName: cleanQueueName,
            jobId: job?.id || cleanImportId,
            attempts: jobAttempts,
            backoffMs: jobBackoffMs,
          },
          'Enqueued order import job'
        );
      }

      return {
        jobId: job?.id || cleanImportId,
        queueName: cleanQueueName,
        attempts: jobAttempts,
        backoff: {
          type: 'exponential',
          delay: jobBackoffMs,
        },
      };
    },

    async close() {
      await queue.close();
      if (ownsConnection) {
        await closeRedisConnection(connection);
      }
    },
  };
}

module.exports = {
  IMPORT_JOB_NAME,
  createImportQueue,
};
