const { z } = require('zod');
const { AppError } = require('../middlewares/errorHandler');

const listOrdersQuerySchema = z.object({
  customerId: z.string().trim().min(1, 'customerId query parameter is required'),
  limit: z.coerce.number().int().min(1).max(100).default(20),
  offset: z.coerce.number().int().min(0).max(1000000).default(0),
});

/**
 * HTTP controller for sharded order read APIs:
 *   - GET /orders/:orderId
 *   - GET /orders?customerId=...&limit=...&offset=...
 *
 * @param {{ orderRepository: ReturnType<import('../modules/orders/orderRepository').createOrderRepository> }} deps
 */
function createOrderReadController({ orderRepository }) {
  if (!orderRepository) {
    throw new Error('orderRepository is required');
  }

  return {
    async getOrderById(req, res) {
      const orderId = String(req.params.orderId || '').trim();
      if (!orderId) {
        throw new AppError('orderId path parameter is required', {
          statusCode: 400,
          code: 'INVALID_ORDER_ID',
        });
      }

      const lookup = await orderRepository.findOrderById(orderId);
      if (!lookup) {
        throw new AppError(`Order "${orderId}" not found`, {
          statusCode: 404,
          code: 'ORDER_NOT_FOUND',
        });
      }

      if (!lookup.found) {
        const message =
          lookup.registryState === 'PENDING' && lookup.importStatus === 'PROCESSING'
            ? `Order "${orderId}" is still pending commit`
            : `Order "${orderId}" not found`;
        throw new AppError(message, {
          statusCode: 404,
          code: lookup.registryState === 'PENDING' ? 'ORDER_PENDING' : 'ORDER_NOT_FOUND',
        });
      }

      res.status(200).json({
        order: lookup.order,
        shard: {
          virtualShardId: lookup.virtualShardId,
          physicalShardId: lookup.physicalShardId,
          registryState: lookup.registryState,
        },
      });
    },

    async listOrdersByCustomer(req, res) {
      const parsed = listOrdersQuerySchema.safeParse(req.query);
      if (!parsed.success) {
        const message = parsed.error.issues
          .map((issue) => `${issue.path.join('.') || 'query'}: ${issue.message}`)
          .join('; ');
        throw new AppError(`Invalid query parameters: ${message}`, {
          statusCode: 400,
          code: 'INVALID_QUERY',
        });
      }

      const result = await orderRepository.listOrdersByCustomerId(parsed.data);
      res.status(200).json(result);
    },
  };
}

module.exports = {
  createOrderReadController,
};
