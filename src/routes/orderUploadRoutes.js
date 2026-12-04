const express = require('express');
const { createOrderUploadController } = require('../controllers/orderUploadController');

/**
 * Register order upload routes.
 * Applies `authMiddleware` when provided (dev-only Bearer auth in non-production).
 *
 * @param {{
 *   orderImportService: ReturnType<import('../modules/imports/orderImportService').createOrderImportService>,
 *   authMiddleware?: import('express').RequestHandler,
 *   maxUploadBytes?: number
 * }} deps
 */
function createOrderUploadRouter({ orderImportService, authMiddleware, maxUploadBytes }) {
  const router = express.Router();
  const controller = createOrderUploadController({
    orderImportService,
    maxUploadBytes,
  });

  if (authMiddleware) {
    router.post('/upload-orders', authMiddleware, controller);
  } else {
    router.post('/upload-orders', controller);
  }

  return router;
}

module.exports = {
  createOrderUploadRouter,
};
