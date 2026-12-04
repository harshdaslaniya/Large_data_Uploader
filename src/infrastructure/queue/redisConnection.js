const IORedis = require('ioredis');

/**
 * Extract non-secret Redis connection metadata for safe structured logging.
 * Never returns username or password.
 * @param {string} redisUrl
 */
function sanitizeRedisMetadata(redisUrl) {
  const parsed = new URL(redisUrl);
  return Object.freeze({
    host: parsed.hostname,
    port: parsed.port ? Number(parsed.port) : 6379,
    db: parsed.pathname && parsed.pathname.length > 1 ? Number(parsed.pathname.slice(1)) || 0 : 0,
    tls: parsed.protocol === 'rediss:',
  });
}

/**
 * Create an ioredis client configured for BullMQ (`maxRetriesPerRequest: null`).
 * @param {{
 *   redisUrl: string,
 *   logger?: import('pino').Logger,
 *   RedisClass?: typeof IORedis
 * }} options
 */
function createRedisConnection({ redisUrl, logger, RedisClass = IORedis }) {
  if (!redisUrl || typeof redisUrl !== 'string') {
    throw new Error('redisUrl is required to create Redis connection');
  }

  const metadata = sanitizeRedisMetadata(redisUrl);

  const client = new RedisClass(redisUrl, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
  });

  client.on('ready', () => {
    if (logger) {
      logger.info({ redis: metadata }, 'Redis connection ready');
    }
  });

  client.on('error', (err) => {
    if (logger) {
      logger.error(
        { redis: metadata, errMessage: err.message, errCode: err.code },
        'Redis connection error'
      );
    }
  });

  return client;
}

/**
 * Gracefully close an ioredis connection without throwing on already-closed sockets.
 * @param {import('ioredis').Redis | null | undefined} client
 */
async function closeRedisConnection(client) {
  if (!client) {
    return;
  }

  if (client.status === 'end') {
    return;
  }

  try {
    await client.quit();
  } catch {
    if (typeof client.disconnect === 'function') {
      client.disconnect();
    }
  }
}

module.exports = {
  sanitizeRedisMetadata,
  createRedisConnection,
  closeRedisConnection,
};
