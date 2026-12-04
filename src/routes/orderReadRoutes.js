const express = require('express');
const { createOrderReadController } = require('../controllers/orderReadController');

/**
 * Register order read routes (`GET /orders`, `GET /orders/:orderId`).
 * @param {{
 *   orderRepository: ReturnType<import('../modules/orders/orderRepository').createOrderRepository>,
 *   authMiddleware?: import('express').RequestHandler
 * }} deps
 */
function createOrderReadRouter({ orderRepository, authMiddleware }) {
  const router = express.Router();
  const controller = createOrderReadController({ orderRepository });

  if (authMiddleware) {
    router.get('/orders', authMiddleware, controller.listOrdersByCustomer);
    router.get('/orders/:orderId', authMiddleware, controller.getOrderById);
  } else {
    router.get('/orders', controller.listOrdersByCustomer);
    router.get('/orders/:orderId', controller.getOrderById);
  }

  return router;
}

module.exports = {
  createOrderReadRouter,
};
