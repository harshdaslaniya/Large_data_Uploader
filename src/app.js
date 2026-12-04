const express = require('express');
const { createRequestLogger } = require('./middlewares/requestLogger');
const { notFoundHandler, createErrorHandler } = require('./middlewares/errorHandler');
const { createHealthRouter } = require('./routes/healthRoutes');
const { createOrderUploadRouter } = require('./routes/orderUploadRoutes');
const { createOrderReadRouter } = require('./routes/orderReadRoutes');
const { createImportReadRouter } = require('./routes/importReadRoutes');

/**
 * Construct the Express application without binding a network port.
 * Keeping app construction separate from `server.listen()` enables fast HTTP testing.
 * @param {{
 *   config: ReturnType<import('./config/env').parseEnv>,
 *   logger: import('pino').Logger,
 *   devAuthMiddleware?: import('express').RequestHandler,
 *   orderImportService?: ReturnType<import('./modules/imports/orderImportService').createOrderImportService>,
 *   orderRepository?: ReturnType<import('./modules/orders/orderRepository').createOrderRepository>,
 *   importRepository?: ReturnType<import('./modules/imports/importRepository').createImportRepository>
 * }} deps
 */
function createApp({
  config,
  logger,
  devAuthMiddleware,
  orderImportService,
  orderRepository,
  importRepository,
}) {
  const app = express();

  app.disable('x-powered-by');
  app.use(express.json({ limit: '1mb' }));
  app.use(createRequestLogger(logger));

  app.use(createHealthRouter(config));

  const authMiddleware = config.NODE_ENV !== 'production' ? devAuthMiddleware : undefined;

  if (authMiddleware) {
    app.get('/dev/me', authMiddleware, (req, res) => {
      res.status(200).json({
        user: req.user,
      });
    });
  }

  if (orderImportService) {
    app.use(
      createOrderUploadRouter({
        orderImportService,
        authMiddleware,
        maxUploadBytes: config.MAX_UPLOAD_BYTES,
      })
    );
  }

  if (orderRepository) {
    app.use(
      createOrderReadRouter({
        orderRepository,
        authMiddleware,
      })
    );
  }

  if (importRepository) {
    app.use(
      createImportReadRouter({
        importRepository,
        authMiddleware,
      })
    );
  }

  app.use(notFoundHandler);
  app.use(createErrorHandler(logger, config.NODE_ENV));

  return app;
}

module.exports = {
  createApp,
};
