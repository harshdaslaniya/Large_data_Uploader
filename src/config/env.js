const path = require('path');
const dotenv = require('dotenv');
const { z } = require('zod');

function isValidPostgresUrl(value) {
  try {
    const parsed = new URL(value);
    return parsed.protocol === 'postgres:' || parsed.protocol === 'postgresql:';
  } catch {
    return false;
  }
}

function isValidRedisUrl(value) {
  try {
    const parsed = new URL(value);
    return parsed.protocol === 'redis:' || parsed.protocol === 'rediss:';
  } catch {
    return false;
  }
}

/**
 * Parse a comma-separated list of `<physical_shard_id>=<postgres_url>` entries.
 * Supports any positive number of physical shards without hardcoding a fixed count.
 * @param {string} rawShardUrls
 * @returns {ReadonlyArray<{ shardId: string, connectionString: string }>}
 */
function parseShardUrls(rawShardUrls) {
  if (typeof rawShardUrls !== 'string' || rawShardUrls.trim() === '') {
    throw new Error('SHARD_URLS must be a non-empty comma-separated list of shardId=url pairs');
  }

  const entries = rawShardUrls
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean);

  if (entries.length === 0) {
    throw new Error('SHARD_URLS must define at least one physical shard');
  }

  const seen = new Set();
  const parsed = entries.map((entry) => {
    const eqIndex = entry.indexOf('=');
    if (eqIndex <= 0 || eqIndex === entry.length - 1) {
      throw new Error(`Invalid SHARD_URLS entry "${entry}". Expected "<shardId>=<postgresUrl>"`);
    }

    const shardId = entry.slice(0, eqIndex).trim();
    const connectionString = entry.slice(eqIndex + 1).trim();

    if (!/^[a-zA-Z0-9_-]+$/.test(shardId)) {
      throw new Error(`Invalid physical shard ID "${shardId}". Use alphanumeric, _ or -`);
    }
    if (seen.has(shardId)) {
      throw new Error(`Duplicate physical shard ID "${shardId}" in SHARD_URLS`);
    }
    if (!isValidPostgresUrl(connectionString)) {
      throw new Error(`Invalid PostgreSQL URL for shard "${shardId}"`);
    }

    seen.add(shardId);
    return Object.freeze({ shardId, connectionString });
  });

  return Object.freeze(parsed);
}

const postgresUrlSchema = z
  .string()
  .trim()
  .refine(isValidPostgresUrl, { message: 'Must be a valid postgres:// or postgresql:// URL' });

const redisUrlSchema = z
  .string()
  .trim()
  .refine(isValidRedisUrl, { message: 'Must be a valid redis:// or rediss:// URL' });

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  LOG_LEVEL: z
    .enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent'])
    .default('info'),
  SERVICE_NAME: z.string().trim().min(1).default('order-import-service'),

  // Sharding & Batch Processing
  GCP_PROJECT_ID: z.string().trim().min(1).optional(),
  GCS_BUCKET_NAME: z.string().trim().min(1).optional(),
  VIRTUAL_SHARD_COUNT: z.coerce.number().int().min(1).max(4096).default(64),
  SHARD_REGISTRY_CACHE_TTL_MS: z.coerce.number().int().min(100).max(3600000).default(30000),
  BATCH_SIZE: z.coerce.number().int().min(1).max(10000).default(500),
  ERROR_BATCH_SIZE: z.coerce.number().int().min(1).max(10000).default(500),
  MAX_UPLOAD_BYTES: z.coerce.number().int().min(1024).max(524288000).default(52428800),

  // PostgreSQL configuration (Milestone 2+)
  CONTROL_DATABASE_URL: postgresUrlSchema.optional(),
  SHARD_URLS: z.string().trim().min(1).optional(),
  PG_POOL_MAX: z.coerce.number().int().min(1).max(100).default(10),
  PG_IDLE_TIMEOUT_MS: z.coerce.number().int().min(1000).max(300000).default(30000),
  PG_CONNECTION_TIMEOUT_MS: z.coerce.number().int().min(500).max(60000).default(5000),

  // Development-only dummy authentication (never enabled in production)
  DEV_AUTH_TOKEN: z.string().trim().min(1).optional(),
  DEV_AUTH_USER_ID: z.string().uuid().optional(),
  DEV_AUTH_USER_NAME: z.string().trim().min(1).default('Demo Admin'),
  DEV_AUTH_USER_EMAIL: z.string().trim().email().default('dev-admin@example.local'),

  // Redis & BullMQ Queue configuration (Milestone 8+)
  REDIS_URL: redisUrlSchema.default('redis://localhost:6379'),
  IMPORT_QUEUE_NAME: z.string().trim().min(1).default('order-imports'),
  IMPORT_JOB_ATTEMPTS: z.coerce.number().int().min(1).max(20).default(4),
  IMPORT_JOB_BACKOFF_MS: z.coerce.number().int().min(100).max(300000).default(2000),
  WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(50).default(2),
});

/**
 * Normalize empty-string env values to undefined so defaults/optional rules apply cleanly.
 * @param {Record<string, string | undefined>} rawEnv
 */
function normalizeRawEnv(rawEnv) {
  const normalized = {};
  for (const [key, value] of Object.entries(rawEnv || {})) {
    if (typeof value === 'string' && value.trim() === '') {
      normalized[key] = undefined;
    } else {
      normalized[key] = value;
    }
  }
  return normalized;
}

/**
 * Parse and validate an environment object against the application schema.
 * @param {Record<string, string | undefined>} rawEnv
 */
function parseEnv(rawEnv = process.env) {
  const result = envSchema.safeParse(normalizeRawEnv(rawEnv));

  if (!result.success) {
    const details = result.error.issues
      .map((issue) => `${issue.path.join('.') || 'env'}: ${issue.message}`)
      .join('; ');
    throw new Error(`Invalid environment configuration: ${details}`);
  }

  const parsedShards = result.data.SHARD_URLS
    ? parseShardUrls(result.data.SHARD_URLS)
    : undefined;

  return Object.freeze({
    ...result.data,
    SHARDS: parsedShards,
  });
}

/**
 * Assert that PostgreSQL connection configuration is present and return normalized DB config.
 * @param {ReturnType<typeof parseEnv>} config
 */
function requireDatabaseConfig(config) {
  if (!config.CONTROL_DATABASE_URL) {
    throw new Error('Missing required environment variable: CONTROL_DATABASE_URL');
  }
  if (!config.SHARDS || config.SHARDS.length === 0) {
    throw new Error('Missing required environment variable: SHARD_URLS');
  }

  return Object.freeze({
    controlDatabaseUrl: config.CONTROL_DATABASE_URL,
    shards: config.SHARDS,
    poolConfig: Object.freeze({
      max: config.PG_POOL_MAX,
      idleTimeoutMillis: config.PG_IDLE_TIMEOUT_MS,
      connectionTimeoutMillis: config.PG_CONNECTION_TIMEOUT_MS,
    }),
  });
}

/**
 * Assert that development-only auth variables are present and never used in production.
 * @param {ReturnType<typeof parseEnv>} config
 */
function requireDevAuthConfig(config) {
  if (config.NODE_ENV === 'production') {
    throw new Error('Development-only authentication cannot be enabled when NODE_ENV=production');
  }
  if (!config.DEV_AUTH_TOKEN) {
    throw new Error('Missing required environment variable: DEV_AUTH_TOKEN');
  }
  if (!config.DEV_AUTH_USER_ID) {
    throw new Error('Missing required environment variable: DEV_AUTH_USER_ID');
  }

  return Object.freeze({
    token: config.DEV_AUTH_TOKEN,
    userId: config.DEV_AUTH_USER_ID,
    userName: config.DEV_AUTH_USER_NAME,
    userEmail: config.DEV_AUTH_USER_EMAIL,
  });
}

/**
 * Assert that GCS configuration is present. Authentication itself uses ADC (`gcloud auth application-default login`
 * or workload identity), never hardcoded key files.
 * @param {ReturnType<typeof parseEnv>} config
 */
function requireGcsConfig(config) {
  if (!config.GCP_PROJECT_ID) {
    throw new Error('Missing required environment variable: GCP_PROJECT_ID');
  }
  if (!config.GCS_BUCKET_NAME) {
    throw new Error('Missing required environment variable: GCS_BUCKET_NAME');
  }

  return Object.freeze({
    projectId: config.GCP_PROJECT_ID,
    bucketName: config.GCS_BUCKET_NAME,
  });
}

/**
 * Return validated Redis and BullMQ queue/retry configuration.
 * @param {ReturnType<typeof parseEnv>} config
 */
function requireQueueConfig(config) {
  if (!config.REDIS_URL) {
    throw new Error('Missing required environment variable: REDIS_URL');
  }

  return Object.freeze({
    redisUrl: config.REDIS_URL,
    queueName: config.IMPORT_QUEUE_NAME,
    jobAttempts: config.IMPORT_JOB_ATTEMPTS,
    jobBackoffMs: config.IMPORT_JOB_BACKOFF_MS,
    workerConcurrency: config.WORKER_CONCURRENCY,
  });
}

/**
 * Load variables from `.env` (unless already provided by the host) and validate them.
 * @param {{ envFilePath?: string }} [options]
 */
function loadEnv(options = {}) {
  const envFilePath = options.envFilePath || path.resolve(process.cwd(), '.env');
  dotenv.config({ path: envFilePath, quiet: true });
  return parseEnv(process.env);
}

module.exports = {
  parseEnv,
  parseShardUrls,
  requireDatabaseConfig,
  requireDevAuthConfig,
  requireGcsConfig,
  requireQueueConfig,
  loadEnv,
};
