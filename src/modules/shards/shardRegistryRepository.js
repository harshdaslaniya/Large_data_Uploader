function mapRegistryRow(row) {
  return Object.freeze({
    virtualShardId: row.virtual_shard_id,
    physicalShardId: row.physical_shard_id,
    status: row.status,
    mappingVersion: Number(row.mapping_version),
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  });
}

/**
 * Repository for virtual-to-physical shard mappings in `orders_control.shard_registry`.
 * @param {import('pg').Pool} controlPool
 */
function createShardRegistryRepository(controlPool) {
  if (!controlPool) {
    throw new Error('controlPool is required');
  }

  return {
    async listAllMappings() {
      const result = await controlPool.query(`
        SELECT
          virtual_shard_id,
          physical_shard_id,
          status,
          mapping_version,
          created_at,
          updated_at
        FROM shard_registry
        ORDER BY virtual_shard_id ASC
      `);

      return result.rows.map(mapRegistryRow);
    },

    async getMaxMappingVersion() {
      const result = await controlPool.query(
        'SELECT COALESCE(MAX(mapping_version), 0) AS max_version FROM shard_registry'
      );
      return Number(result.rows[0]?.max_version || 0);
    },

    /**
     * Idempotently distribute `0 .. virtualShardCount - 1` evenly across any N configured physical shards.
     * Existing virtual shard rows are preserved via `ON CONFLICT (virtual_shard_id) DO NOTHING`.
     * @param {{ virtualShardCount: number, physicalShardIds: ReadonlyArray<string>, mappingVersion?: number }} params
     */
    async seedInitialMappings({ virtualShardCount, physicalShardIds, mappingVersion = 1 }) {
      if (!Number.isInteger(virtualShardCount) || virtualShardCount < 1) {
        throw new Error('virtualShardCount must be a positive integer');
      }
      if (!Array.isArray(physicalShardIds) || physicalShardIds.length === 0) {
        throw new Error('physicalShardIds must contain at least one physical shard ID');
      }

      const virtualIds = [];
      const targetPhysicalIds = [];
      const distribution = Object.fromEntries(physicalShardIds.map((id) => [id, 0]));

      for (let v = 0; v < virtualShardCount; v += 1) {
        const physicalShardId = physicalShardIds[v % physicalShardIds.length];
        virtualIds.push(v);
        targetPhysicalIds.push(physicalShardId);
        distribution[physicalShardId] += 1;
      }

      const client = await controlPool.connect();
      try {
        await client.query('BEGIN');
        const insertResult = await client.query(
          `
            INSERT INTO shard_registry (virtual_shard_id, physical_shard_id, status, mapping_version)
            SELECT v_id, p_id, 'ACTIVE', $3
            FROM UNNEST($1::integer[], $2::text[]) AS t(v_id, p_id)
            ON CONFLICT (virtual_shard_id) DO NOTHING
            RETURNING virtual_shard_id
          `,
          [virtualIds, targetPhysicalIds, mappingVersion]
        );
        await client.query('COMMIT');

        const insertedCount = insertResult.rowCount || 0;
        return {
          totalVirtualShards: virtualShardCount,
          insertedCount,
          skippedCount: virtualShardCount - insertedCount,
          distribution,
        };
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      } finally {
        client.release();
      }
    },
  };
}

module.exports = {
  createShardRegistryRepository,
};
