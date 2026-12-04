/**
 * Order persistence repository supporting sharded, transactional batch inserts with global
 * `order_id` uniqueness coordination via `orders_control.order_registry`.
 *
 * Ownership & concurrency policy:
 *   1. Intra-batch duplicates (same `order_id` within one batch) are skipped first.
 *   2. `claimOrders` claims new `order_id`s with an operation-scoped `(importId, claimToken)`.
 *   3. `COMMITTED` rows and `PENDING` rows owned by an active `PROCESSING` import are never
 *      stolen or double-inserted; they are counted safely as `duplicateRows`.
 *   4. Only orphaned `PENDING` rows whose owning import is no longer `PROCESSING` are reconciled
 *      against their recorded shard using compare-and-swap on `(order_id, owningImportId)`.
 *   5. `confirmCommittedOrders` and `releasePendingClaims` only mutate claims matching `(importId, claimToken)`.
 */
function createOrderRepository({
  shardRouter,
  orderRegistryRepository,
  getShardPoolById,
  logger,
}) {
  if (!shardRouter || typeof shardRouter.resolveOrderTarget !== 'function') {
    throw new Error('shardRouter.resolveOrderTarget is required');
  }

  async function reconcileOrphanedPending(
    reconcilablePending,
    rowsByOrderId,
    targetShardId,
    importId,
    claimToken
  ) {
    if (!reconcilablePending || reconcilablePending.length === 0) {
      return { reclaimedOrderIds: [], reconciledDuplicateCount: 0 };
    }

    const byRecordedShard = new Map();
    for (const item of reconcilablePending) {
      let list = byRecordedShard.get(item.existingPhysicalShardId);
      if (!list) {
        list = [];
        byRecordedShard.set(item.existingPhysicalShardId, list);
      }
      list.push(item);
    }

    const presentItems = [];
    const absentOrders = [];

    for (const [recordedShardId, items] of byRecordedShard.entries()) {
      const checkIds = items.map((i) => i.orderId);
      let existingOnShardSet = new Set();

      if (getShardPoolById) {
        const pool = getShardPoolById(recordedShardId);
        const res = await pool.query(
          'SELECT order_id FROM orders WHERE order_id = ANY($1::text[])',
          [checkIds]
        );
        existingOnShardSet = new Set(res.rows.map((r) => r.order_id));
      }

      for (const item of items) {
        if (existingOnShardSet.has(item.orderId)) {
          presentItems.push({
            orderId: item.orderId,
            owningImportId: item.owningImportId,
          });
          if (logger && item.existingCustomerId !== rowsByOrderId.get(item.orderId)?.customer_id) {
            logger.warn(
              {
                importId,
                orderId: item.orderId,
                existingCustomerId: item.existingCustomerId,
                incomingCustomerId: rowsByOrderId.get(item.orderId)?.customer_id,
                existingShardId: recordedShardId,
              },
              'Duplicate order_id skipped across customer_id/shard boundary during reconciliation'
            );
          }
        } else {
          const incoming = rowsByOrderId.get(item.orderId);
          if (incoming) {
            absentOrders.push({
              ...incoming,
              expectedImportId: item.owningImportId,
              expectedClaimToken: item.owningClaimToken ?? null,
            });
          }
        }
      }
    }

    if (presentItems.length > 0) {
      await orderRegistryRepository.promoteReconciledOrders({ items: presentItems });
    }

    let reclaimedOrderIds = [];
    if (absentOrders.length > 0) {
      const reclaimResult = await orderRegistryRepository.reclaimPendingOrders({
        orders: absentOrders,
        physicalShardId: targetShardId,
        importId,
        claimToken,
      });
      reclaimedOrderIds = reclaimResult.reclaimedOrderIds;
    }

    return {
      reclaimedOrderIds,
      reconciledDuplicateCount: reconcilablePending.length - reclaimedOrderIds.length,
    };
  }

  function mapOrderRow(row) {
    return {
      orderId: row.order_id,
      customerId: row.customer_id,
      orderDate: row.order_date,
      orderAmount: row.order_amount,
      status: row.status,
      virtualShardId: row.virtual_shard_id,
      importId: row.import_id,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  return {
    async findOrderById(orderId) {
      if (!orderRegistryRepository || typeof orderRegistryRepository.findByOrderId !== 'function') {
        throw new Error('orderRegistryRepository.findByOrderId is required for findOrderById');
      }
      if (!getShardPoolById) {
        throw new Error('getShardPoolById is required for findOrderById');
      }

      const registryEntry = await orderRegistryRepository.findByOrderId(orderId);
      if (!registryEntry) {
        return null;
      }

      // Query ONLY the single physical shard recorded in order_registry (no scatter-gather)
      const shardPool = getShardPoolById(registryEntry.physical_shard_id);
      const result = await shardPool.query(
        `
          SELECT
            order_id,
            customer_id,
            order_date,
            order_amount::text AS order_amount,
            status,
            virtual_shard_id,
            import_id,
            created_at,
            updated_at
          FROM orders
          WHERE order_id = $1
          LIMIT 1
        `,
        [orderId]
      );

      const orderRow = result.rows[0];
      if (!orderRow) {
        return {
          found: false,
          registryState: registryEntry.state,
          importStatus: registryEntry.import_status,
          physicalShardId: registryEntry.physical_shard_id,
          virtualShardId: registryEntry.virtual_shard_id,
        };
      }

      return {
        found: true,
        registryState: registryEntry.state,
        physicalShardId: registryEntry.physical_shard_id,
        virtualShardId: registryEntry.virtual_shard_id,
        order: mapOrderRow(orderRow),
      };
    },

    async listOrdersByCustomerId({ customerId, limit = 20, offset = 0 }) {
      const target = await shardRouter.resolveOrderTarget(customerId, {
        operation: 'read',
      });

      const normalizedCustomerId = customerId.trim();

      const [countRes, rowsRes] = await Promise.all([
        target.pool.query(
          'SELECT COUNT(*)::integer AS total FROM orders WHERE customer_id = $1',
          [normalizedCustomerId]
        ),
        target.pool.query(
          `
            SELECT
              order_id,
              customer_id,
              order_date,
              order_amount::text AS order_amount,
              status,
              virtual_shard_id,
              import_id,
              created_at,
              updated_at
            FROM orders
            WHERE customer_id = $1
            ORDER BY order_date DESC, order_id ASC
            LIMIT $2 OFFSET $3
          `,
          [normalizedCustomerId, limit, offset]
        ),
      ]);

      const total = countRes.rows[0]?.total || 0;
      const orders = rowsRes.rows.map(mapOrderRow);

      return {
        customerId: normalizedCustomerId,
        shard: {
          virtualShardId: target.virtualShardId,
          physicalShardId: target.physicalShardId,
        },
        pagination: {
          limit,
          offset,
          total,
          hasMore: offset + orders.length < total,
        },
        orders,
      };
    },

    async insertOrderBatch({ orders, importId, batchNumber }) {
      if (!Array.isArray(orders) || orders.length === 0) {
        return {
          batchRows: 0,
          insertedRows: 0,
          duplicateRows: 0,
          shardBreakdown: {},
        };
      }

      // 1. Intra-batch deduplication by order_id
      const seenOrderCustomer = new Map();
      const dedupedOrders = [];
      let intraBatchDuplicates = 0;

      for (const order of orders) {
        if (seenOrderCustomer.has(order.order_id)) {
          intraBatchDuplicates += 1;
          const firstCustomerId = seenOrderCustomer.get(order.order_id);
          if (logger && firstCustomerId !== order.customer_id) {
            logger.warn(
              {
                importId,
                batchNumber,
                orderId: order.order_id,
                firstCustomerId,
                conflictingCustomerId: order.customer_id,
              },
              'Intra-batch duplicate order_id with conflicting customer_id skipped'
            );
          }
          continue;
        }
        seenOrderCustomer.set(order.order_id, order.customer_id);
        dedupedOrders.push(order);
      }

      // 2. Route deduplicated orders by customer_id and group by physical shard
      const groupedByShard = new Map();

      for (const order of dedupedOrders) {
        const target = await shardRouter.resolveOrderTarget(order.customer_id, {
          operation: 'write',
        });

        let group = groupedByShard.get(target.physicalShardId);
        if (!group) {
          group = {
            pool: target.pool,
            physicalShardId: target.physicalShardId,
            rows: [],
          };
          groupedByShard.set(target.physicalShardId, group);
        }

        group.rows.push({
          ...order,
          virtual_shard_id: target.virtualShardId,
        });
      }

      let totalInserted = 0;
      let totalDuplicates = intraBatchDuplicates;
      const shardBreakdown = {};

      // 3. Persist each shard group with operation-owned claims
      for (const [shardId, group] of groupedByShard.entries()) {
        const rowsByOrderId = new Map(group.rows.map((r) => [r.order_id, r]));
        let rowsToInsert = group.rows;
        let claimedForShard = [];
        let claimToken = null;
        let registryDuplicates = 0;

        if (orderRegistryRepository) {
          const claim = await orderRegistryRepository.claimOrders({
            orders: group.rows,
            physicalShardId: shardId,
            importId,
          });
          claimToken = claim.claimToken;

          for (const dup of [...claim.committedDuplicates, ...claim.activePendingDuplicates]) {
            if (logger && dup.existingCustomerId !== rowsByOrderId.get(dup.orderId)?.customer_id) {
              logger.warn(
                {
                  importId,
                  batchNumber,
                  orderId: dup.orderId,
                  existingCustomerId: dup.existingCustomerId,
                  incomingCustomerId: rowsByOrderId.get(dup.orderId)?.customer_id,
                  existingShardId: dup.existingPhysicalShardId,
                },
                'Duplicate order_id skipped across customer_id/shard boundary'
              );
            }
          }

          const reconciled = await reconcileOrphanedPending(
            claim.reconcilablePending,
            rowsByOrderId,
            shardId,
            importId,
            claimToken
          );

          claimedForShard = [...claim.claimedOrderIds, ...reconciled.reclaimedOrderIds];
          const insertableSet = new Set(claimedForShard);
          rowsToInsert = group.rows.filter((r) => insertableSet.has(r.order_id));
          registryDuplicates =
            claim.committedDuplicates.length +
            claim.activePendingDuplicates.length +
            reconciled.reconciledDuplicateCount;
        }

        if (rowsToInsert.length === 0) {
          totalDuplicates += registryDuplicates;
          shardBreakdown[shardId] = {
            attempted: group.rows.length,
            inserted: 0,
            duplicates: registryDuplicates,
          };
          continue;
        }

        const orderIds = [];
        const customerIds = [];
        const orderDates = [];
        const orderAmounts = [];
        const statuses = [];
        const virtualShardIds = [];
        const importIds = [];

        for (const row of rowsToInsert) {
          orderIds.push(row.order_id);
          customerIds.push(row.customer_id);
          orderDates.push(row.order_date);
          orderAmounts.push(row.order_amount);
          statuses.push(row.status);
          virtualShardIds.push(row.virtual_shard_id);
          importIds.push(importId);
        }

        const client = await group.pool.connect();
        let insertedCount = 0;
        try {
          await client.query('BEGIN');
          const result = await client.query(
            `
              INSERT INTO orders (
                order_id,
                customer_id,
                order_date,
                order_amount,
                status,
                virtual_shard_id,
                import_id
              )
              SELECT *
              FROM UNNEST(
                $1::text[],
                $2::text[],
                $3::timestamptz[],
                $4::numeric[],
                $5::text[],
                $6::integer[],
                $7::uuid[]
              )
              ON CONFLICT (order_id) DO NOTHING
              RETURNING order_id
            `,
            [
              orderIds,
              customerIds,
              orderDates,
              orderAmounts,
              statuses,
              virtualShardIds,
              importIds,
            ]
          );
          await client.query('COMMIT');
          insertedCount = result.rowCount || 0;
        } catch (err) {
          await client.query('ROLLBACK');
          if (orderRegistryRepository && claimedForShard.length > 0) {
            try {
              await orderRegistryRepository.releasePendingClaims({
                orderIds: claimedForShard,
                importId,
                claimToken,
              });
            } catch (cleanupErr) {
              if (logger) {
                logger.error(
                  {
                    importId,
                    batchNumber,
                    shardId,
                    errMessage: cleanupErr.message,
                  },
                  'Failed to release PENDING order_registry claims after shard rollback'
                );
              }
            }
          }

          if (logger) {
            logger.error(
              {
                importId,
                batchNumber,
                shardId,
                attempted: rowsToInsert.length,
                errMessage: err.message,
                errCode: err.code,
              },
              'Shard order batch transaction rolled back'
            );
          }
          err.partialBatchResult = {
            insertedRows: totalInserted,
            duplicateRows: totalDuplicates,
          };
          throw err;
        } finally {
          client.release();
        }

        if (orderRegistryRepository && claimedForShard.length > 0) {
          await orderRegistryRepository.confirmCommittedOrders({
            orderIds: claimedForShard,
            importId,
            claimToken,
          });
        }

        const shardDuplicates = rowsToInsert.length - insertedCount;
        const totalShardDuplicates = registryDuplicates + shardDuplicates;

        totalInserted += insertedCount;
        totalDuplicates += totalShardDuplicates;
        shardBreakdown[shardId] = {
          attempted: group.rows.length,
          inserted: insertedCount,
          duplicates: totalShardDuplicates,
        };

        if (logger) {
          logger.info(
            {
              importId,
              batchNumber,
              shardId,
              attempted: group.rows.length,
              insertedCount,
              duplicateCount: totalShardDuplicates,
            },
            'Persisted order batch to shard'
          );
        }
      }

      return {
        batchRows: orders.length,
        insertedRows: totalInserted,
        duplicateRows: totalDuplicates,
        shardBreakdown,
      };
    },
  };
}

module.exports = {
  createOrderRepository,
};
