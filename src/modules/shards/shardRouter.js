const { AppError } = require('../../middlewares/errorHandler');
const { computeVirtualShardId } = require('./hasher');

const VALID_OPERATIONS = new Set(['read', 'write']);

/**
 * Centralized application-level shard router:
 *   customer_id -> deterministic hash -> virtual_shard_id -> shard_registry (TTL cache) -> physical_shard_id -> pg.Pool
 *
 * Controllers, parsers, and order repositories must delegate all shard decisions here.
 *
 * @param {{
 *   virtualShardCount?: number,
 *   cacheTtlMs?: number,
 *   registryRepository: { listAllMappings: () => Promise<ReadonlyArray<any>> },
 *   postgresManager: { getShardPool: (physicalShardId: string) => import('pg').Pool },
 *   logger?: import('pino').Logger,
 *   nowFn?: () => number
 * }} options
 */
function createShardRouter({
  virtualShardCount = 64,
  cacheTtlMs = 30000,
  registryRepository,
  postgresManager,
  logger,
  nowFn = () => Date.now(),
}) {
  if (!Number.isInteger(virtualShardCount) || virtualShardCount < 1) {
    throw new Error('virtualShardCount must be a positive integer');
  }
  if (!Number.isInteger(cacheTtlMs) || cacheTtlMs < 1) {
    throw new Error('cacheTtlMs must be a positive integer');
  }
  if (!registryRepository || typeof registryRepository.listAllMappings !== 'function') {
    throw new Error('registryRepository.listAllMappings is required');
  }
  if (!postgresManager || typeof postgresManager.getShardPool !== 'function') {
    throw new Error('postgresManager.getShardPool is required');
  }

  let cachedMappings = null;
  let cacheLoadedAt = 0;
  let cachedVersion = 0;
  let inflightRefresh = null;

  async function loadCache() {
    const rows = await registryRepository.listAllMappings();
    const nextMap = new Map();
    let maxVersion = 0;

    for (const row of rows) {
      nextMap.set(row.virtualShardId, row);
      if (row.mappingVersion > maxVersion) {
        maxVersion = row.mappingVersion;
      }
    }

    cachedMappings = nextMap;
    cachedVersion = maxVersion;
    cacheLoadedAt = nowFn();

    if (logger) {
      logger.debug(
        {
          virtualShardEntries: nextMap.size,
          mappingVersion: cachedVersion,
          cacheTtlMs,
        },
        'Refreshed shard registry cache'
      );
    }

    return cachedMappings;
  }

  async function refreshCache() {
    if (!inflightRefresh) {
      inflightRefresh = loadCache().finally(() => {
        inflightRefresh = null;
      });
    }
    return inflightRefresh;
  }

  async function ensureCacheFresh() {
    const isUnloaded = cachedMappings === null;
    const isExpired = nowFn() - cacheLoadedAt >= cacheTtlMs;
    if (isUnloaded || isExpired) {
      await refreshCache();
    }
    return cachedMappings;
  }

  function validateEntryForOperation(virtualShardId, entry, operation) {
    if (!entry) {
      throw new AppError(`No shard registry mapping found for virtual shard ${virtualShardId}`, {
        statusCode: 503,
        code: 'SHARD_NOT_FOUND',
      });
    }

    if (entry.status === 'INACTIVE') {
      throw new AppError(`Virtual shard ${virtualShardId} is INACTIVE`, {
        statusCode: 503,
        code: 'SHARD_INACTIVE',
      });
    }

    if (entry.status === 'MIGRATING') {
      throw new AppError(
        `Virtual shard ${virtualShardId} is currently MIGRATING and unavailable for ${operation}s`,
        {
          statusCode: 503,
          code: 'SHARD_MIGRATING',
        }
      );
    }

    if (entry.status === 'READ_ONLY' && operation === 'write') {
      throw new AppError(
        `Virtual shard ${virtualShardId} is READ_ONLY and cannot accept writes`,
        {
          statusCode: 503,
          code: 'SHARD_READ_ONLY',
        }
      );
    }

    if (entry.status !== 'ACTIVE' && entry.status !== 'READ_ONLY') {
      throw new AppError(
        `Virtual shard ${virtualShardId} has unsupported status "${entry.status}"`,
        {
          statusCode: 503,
          code: 'SHARD_INVALID_STATUS',
        }
      );
    }
  }

  function getVirtualShardId(customerId) {
    return computeVirtualShardId(customerId, virtualShardCount);
  }

  async function resolvePhysicalShard(virtualShardId, options = {}) {
    if (
      !Number.isInteger(virtualShardId) ||
      virtualShardId < 0 ||
      virtualShardId >= virtualShardCount
    ) {
      throw new AppError(
        `virtualShardId must be an integer between 0 and ${virtualShardCount - 1}`,
        {
          statusCode: 400,
          code: 'INVALID_VIRTUAL_SHARD',
        }
      );
    }

    const operation = options.operation || 'write';
    if (!VALID_OPERATIONS.has(operation)) {
      throw new Error(`Unsupported shard routing operation: ${operation}`);
    }

    const mappings = await ensureCacheFresh();
    const entry = mappings.get(virtualShardId);
    validateEntryForOperation(virtualShardId, entry, operation);

    return Object.freeze({
      virtualShardId: entry.virtualShardId,
      physicalShardId: entry.physicalShardId,
      status: entry.status,
      mappingVersion: entry.mappingVersion,
    });
  }

  async function resolveOrderTarget(customerId, options = {}) {
    const virtualShardId = getVirtualShardId(customerId);
    const resolved = await resolvePhysicalShard(virtualShardId, options);

    let pool;
    try {
      pool = postgresManager.getShardPool(resolved.physicalShardId);
    } catch (err) {
      throw new AppError(
        `Physical shard "${resolved.physicalShardId}" for virtual shard ${virtualShardId} is not configured in pool manager`,
        {
          statusCode: 503,
          code: 'PHYSICAL_SHARD_UNAVAILABLE',
        }
      );
    }

    return {
      pool,
      virtualShardId: resolved.virtualShardId,
      physicalShardId: resolved.physicalShardId,
      status: resolved.status,
      mappingVersion: resolved.mappingVersion,
    };
  }

  async function getOrderShardPool(customerId, options = {}) {
    const target = await resolveOrderTarget(customerId, options);
    return target.pool;
  }

  return {
    getVirtualShardId,
    resolvePhysicalShard,
    resolveOrderTarget,
    getOrderShardPool,
    refreshCache,
    getCacheStats() {
      return {
        virtualShardCount,
        cacheTtlMs,
        entriesLoaded: cachedMappings ? cachedMappings.size : 0,
        mappingVersion: cachedVersion,
        loadedAt: cacheLoadedAt || null,
      };
    },
  };
}

module.exports = {
  createShardRouter,
};
