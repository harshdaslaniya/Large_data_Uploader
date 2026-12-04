const crypto = require('crypto');
const { AppError } = require('../../middlewares/errorHandler');

/**
 * Validate and normalize a shard key (`customer_id`) before hashing.
 * @param {unknown} customerId
 * @returns {string}
 */
function normalizeShardKey(customerId) {
  if (typeof customerId !== 'string' || customerId.trim() === '') {
    throw new AppError('customer_id must be a non-empty string for shard routing', {
      statusCode: 400,
      code: 'INVALID_SHARD_KEY',
    });
  }
  return customerId.trim();
}

/**
 * Deterministically hash a `customer_id` into a virtual shard ID in `[0, virtualShardCount - 1]`.
 *
 * Uses SHA-256 (unsigned 32-bit big-endian prefix mod virtualShardCount) so placement is
 * platform-independent, uniform across sequential customer IDs, and completely deterministic.
 *
 * @param {string} customerId
 * @param {number} [virtualShardCount=64]
 * @returns {number}
 */
function computeVirtualShardId(customerId, virtualShardCount = 64) {
  if (!Number.isInteger(virtualShardCount) || virtualShardCount < 1) {
    throw new Error('virtualShardCount must be a positive integer');
  }

  const normalizedKey = normalizeShardKey(customerId);
  const digest = crypto.createHash('sha256').update(normalizedKey, 'utf8').digest();
  const unsigned32 = digest.readUInt32BE(0);
  return unsigned32 % virtualShardCount;
}

module.exports = {
  normalizeShardKey,
  computeVirtualShardId,
};
