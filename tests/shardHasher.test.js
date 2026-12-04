const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { computeVirtualShardId } = require('../src/modules/shards/hasher');

describe('Deterministic Shard Hasher (customer_id -> virtual_shard_id)', () => {
  it('matches fixed SHA-256 test vectors deterministically', () => {
    assert.equal(computeVirtualShardId('cust_1001', 64), 7);
    assert.equal(computeVirtualShardId('cust_1002', 64), 52);
    assert.equal(computeVirtualShardId('cust_1003', 64), 63);
    assert.equal(computeVirtualShardId('cust_vip_42', 64), 54);

    // Configurable virtual shard count (128)
    assert.equal(computeVirtualShardId('cust_1001', 128), 7);
    assert.equal(computeVirtualShardId('cust_1003', 128), 127);
  });

  it('produces identical results across repeated calls and trims surrounding whitespace', () => {
    const first = computeVirtualShardId('customer_alpha_99', 64);
    for (let i = 0; i < 20; i += 1) {
      assert.equal(computeVirtualShardId('customer_alpha_99', 64), first);
    }
    assert.equal(computeVirtualShardId('  customer_alpha_99  ', 64), first);
  });

  it('distributes distinct customer IDs across multiple virtual shards within bounds', () => {
    const virtualShardCount = 16;
    const seen = new Set();

    for (let i = 0; i < 200; i += 1) {
      const virtualShardId = computeVirtualShardId(`cust_${i}`, virtualShardCount);
      assert.ok(Number.isInteger(virtualShardId));
      assert.ok(virtualShardId >= 0 && virtualShardId < virtualShardCount);
      seen.add(virtualShardId);
    }

    assert.equal(seen.size, virtualShardCount);
  });

  it('rejects empty, whitespace-only, or non-string customer IDs', () => {
    assert.throws(() => computeVirtualShardId('', 64), (err) => err.code === 'INVALID_SHARD_KEY');
    assert.throws(
      () => computeVirtualShardId('   ', 64),
      (err) => err.code === 'INVALID_SHARD_KEY'
    );
    assert.throws(
      () => computeVirtualShardId(null, 64),
      (err) => err.code === 'INVALID_SHARD_KEY'
    );
  });
});
