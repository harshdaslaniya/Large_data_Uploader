const crypto = require('crypto');

/**
 * Control-plane global `order_id` registry (`orders_control.order_registry`).
 *
 * Ownership & concurrency model:
 *   - Every `PENDING` claim is owned by `(import_id, claim_token)` and linked to `imports.status`.
 *   - Concurrent imports racing on the same `order_id` are serialized by `PRIMARY KEY (order_id)`:
 *     only one import inserts the `PENDING` claim; the other inspects `order_registry JOIN imports`
 *     under `FOR UPDATE OF r`. If the owning import is still `PROCESSING`, the concurrent import
 *     MUST NOT steal or reclaim the `PENDING` row and skips it as an active duplicate.
 *   - An orphaned `PENDING` claim is eligible for reconciliation ONLY when its owning import is no
 *     longer `PROCESSING`, and reclaim uses compare-and-swap on `(order_id, import_id, state='PENDING')`.
 *   - `confirmCommittedOrders` and `releasePendingClaims` require matching `(import_id, claim_token)`
 *     so an operation can never confirm or delete another operation's claims.
 *
 * @param {import('pg').Pool} controlPool
 */
function createOrderRegistryRepository(controlPool) {
  if (!controlPool) {
    throw new Error('controlPool is required');
  }

  return {
    /**
     * Find global registry entry for `GET /orders/:orderId`.
     * @param {string} orderId
     */
    async findByOrderId(orderId) {
      const result = await controlPool.query(
        `
          SELECT
            r.order_id,
            r.customer_id,
            r.virtual_shard_id,
            r.physical_shard_id,
            r.import_id,
            r.state,
            r.created_at,
            r.updated_at,
            i.status AS import_status
          FROM order_registry r
          JOIN imports i ON i.id = r.import_id
          WHERE r.order_id = $1
          LIMIT 1
        `,
        [orderId]
      );

      return result.rows[0] || null;
    },

    /**
     * Claim global `order_id`s as `PENDING` owned by `(importId, claimToken)`.
     * @param {{
     *   orders: ReadonlyArray<{ order_id: string, customer_id: string, virtual_shard_id: number }>,
     *   physicalShardId: string,
     *   importId: string,
     *   claimToken?: string
     * }} params
     */
    async claimOrders({ orders, physicalShardId, importId, claimToken = crypto.randomUUID() }) {
      if (!Array.isArray(orders) || orders.length === 0) {
        return {
          claimToken,
          claimedOrderIds: [],
          committedDuplicates: [],
          activePendingDuplicates: [],
          reconcilablePending: [],
        };
      }

      const orderIds = orders.map((o) => o.order_id);
      const customerIds = orders.map((o) => o.customer_id);
      const virtualShardIds = orders.map((o) => o.virtual_shard_id);
      const physicalShardIds = orders.map(() => physicalShardId);
      const importIds = orders.map(() => importId);
      const claimTokens = orders.map(() => claimToken);
      const pendingStates = orders.map(() => 'PENDING');

      const client = await controlPool.connect();
      try {
        await client.query('BEGIN');

        const insertRes = await client.query(
          `
            INSERT INTO order_registry (
              order_id,
              customer_id,
              virtual_shard_id,
              physical_shard_id,
              import_id,
              claim_token,
              state
            )
            SELECT *
            FROM UNNEST(
              $1::text[],
              $2::text[],
              $3::integer[],
              $4::text[],
              $5::uuid[],
              $6::uuid[],
              $7::text[]
            )
            ON CONFLICT (order_id) DO NOTHING
            RETURNING order_id
          `,
          [
            orderIds,
            customerIds,
            virtualShardIds,
            physicalShardIds,
            importIds,
            claimTokens,
            pendingStates,
          ]
        );

        const newlyClaimedSet = new Set(insertRes.rows.map((r) => r.order_id));
        const conflictingIds = orderIds.filter((id) => !newlyClaimedSet.has(id));

        const committedDuplicates = [];
        const activePendingDuplicates = [];
        const reconcilablePending = [];

        if (conflictingIds.length > 0) {
          const existingRes = await client.query(
            `
              SELECT
                r.order_id,
                r.customer_id,
                r.virtual_shard_id,
                r.physical_shard_id,
                r.import_id,
                r.claim_token,
                r.state,
                i.status AS import_status
              FROM order_registry r
              JOIN imports i ON i.id = r.import_id
              WHERE r.order_id = ANY($1::text[])
              FOR UPDATE OF r
            `,
            [conflictingIds]
          );

          for (const row of existingRes.rows) {
            if (row.state === 'COMMITTED') {
              committedDuplicates.push({
                orderId: row.order_id,
                existingCustomerId: row.customer_id,
                existingPhysicalShardId: row.physical_shard_id,
              });
            } else if (row.import_id === importId && row.claim_token !== claimToken) {
              // Stale PENDING claim left by an earlier crashed/retrying attempt of this SAME importId.
              reconcilablePending.push({
                orderId: row.order_id,
                existingCustomerId: row.customer_id,
                existingVirtualShardId: row.virtual_shard_id,
                existingPhysicalShardId: row.physical_shard_id,
                owningImportId: row.import_id,
                owningClaimToken: row.claim_token,
              });
            } else if (row.import_status === 'PROCESSING') {
              // Owned by a DIFFERENT active in-flight import; must NOT steal or double-insert.
              activePendingDuplicates.push({
                orderId: row.order_id,
                existingCustomerId: row.customer_id,
                existingPhysicalShardId: row.physical_shard_id,
                owningImportId: row.import_id,
              });
            } else {
              // Owning import is no longer PROCESSING (crashed/failed); safe to reconcile.
              reconcilablePending.push({
                orderId: row.order_id,
                existingCustomerId: row.customer_id,
                existingVirtualShardId: row.virtual_shard_id,
                existingPhysicalShardId: row.physical_shard_id,
                owningImportId: row.import_id,
                owningClaimToken: row.claim_token,
              });
            }
          }
        }

        await client.query('COMMIT');

        return {
          claimToken,
          claimedOrderIds: Array.from(newlyClaimedSet),
          committedDuplicates,
          activePendingDuplicates,
          reconcilablePending,
        };
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      } finally {
        client.release();
      }
    },

    /**
     * Reclaim orphaned `PENDING` claims (verified absent on shard and owning import not PROCESSING)
     * using compare-and-swap on the previous owning `import_id`.
     */
    async reclaimPendingOrders({ orders, physicalShardId, importId, claimToken }) {
      if (!Array.isArray(orders) || orders.length === 0) {
        return { reclaimedOrderIds: [] };
      }

      const orderIds = orders.map((o) => o.order_id);
      const customerIds = orders.map((o) => o.customer_id);
      const virtualShardIds = orders.map((o) => o.virtual_shard_id);
      const expectedImportIds = orders.map((o) => o.expectedImportId);
      const expectedClaimTokens = orders.map((o) => o.expectedClaimToken ?? null);

      const res = await controlPool.query(
        `
          UPDATE order_registry AS r
          SET
            customer_id = u.customer_id,
            virtual_shard_id = u.virtual_shard_id,
            physical_shard_id = $4,
            import_id = $5,
            claim_token = $6,
            state = 'PENDING',
            updated_at = NOW()
          FROM UNNEST(
            $1::text[],
            $2::text[],
            $3::integer[],
            $7::uuid[],
            $8::uuid[]
          ) AS u(order_id, customer_id, virtual_shard_id, expected_import_id, expected_claim_token)
          WHERE r.order_id = u.order_id
            AND r.state = 'PENDING'
            AND r.import_id = u.expected_import_id
            AND r.claim_token IS NOT DISTINCT FROM u.expected_claim_token
          RETURNING r.order_id
        `,
        [
          orderIds,
          customerIds,
          virtualShardIds,
          physicalShardId,
          importId,
          claimToken,
          expectedImportIds,
          expectedClaimTokens,
        ]
      );

      return {
        reclaimedOrderIds: res.rows.map((r) => r.order_id),
      };
    },

    /**
     * Promote `PENDING` claims owned by `(importId, claimToken)` to `COMMITTED`.
     */
    async confirmCommittedOrders({ orderIds, importId, claimToken }) {
      if (!Array.isArray(orderIds) || orderIds.length === 0) {
        return { updatedCount: 0 };
      }

      const res = await controlPool.query(
        `
          UPDATE order_registry
          SET state = 'COMMITTED', updated_at = NOW()
          WHERE order_id = ANY($1::text[])
            AND import_id = $2::uuid
            AND ($3::uuid IS NULL OR claim_token = $3::uuid)
            AND state = 'PENDING'
        `,
        [orderIds, importId, claimToken || null]
      );

      return { updatedCount: res.rowCount || 0 };
    },

    /**
     * Promote orphaned `PENDING` claims that were verified present on their recorded shard.
     */
    async promoteReconciledOrders({ items }) {
      if (!Array.isArray(items) || items.length === 0) {
        return { updatedCount: 0 };
      }

      const orderIds = items.map((i) => i.orderId);
      const owningImportIds = items.map((i) => i.owningImportId);

      const res = await controlPool.query(
        `
          UPDATE order_registry AS r
          SET state = 'COMMITTED', updated_at = NOW()
          FROM UNNEST($1::text[], $2::uuid[]) AS u(order_id, owning_import_id)
          WHERE r.order_id = u.order_id
            AND r.import_id = u.owning_import_id
            AND r.state = 'PENDING'
        `,
        [orderIds, owningImportIds]
      );

      return { updatedCount: res.rowCount || 0 };
    },

    /**
     * Compensating cleanup: delete `PENDING` claims owned ONLY by `(importId, claimToken)`.
     */
    async releasePendingClaims({ orderIds, importId, claimToken }) {
      if (!Array.isArray(orderIds) || orderIds.length === 0) {
        return { deletedCount: 0 };
      }

      const res = await controlPool.query(
        `
          DELETE FROM order_registry
          WHERE order_id = ANY($1::text[])
            AND import_id = $2::uuid
            AND ($3::uuid IS NULL OR claim_token = $3::uuid)
            AND state = 'PENDING'
        `,
        [orderIds, importId, claimToken || null]
      );

      return { deletedCount: res.rowCount || 0 };
    },
  };
}

module.exports = {
  createOrderRegistryRepository,
};
