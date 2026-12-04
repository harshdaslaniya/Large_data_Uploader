const express = require('express');
const { createHealthController } = require('../controllers/healthController');

/**
 * Register health check endpoints.
 * @param {{ SERVICE_NAME: string, NODE_ENV: string }} config
 */
function createHealthRouter(config) {
  const router = express.Router();
  const controller = createHealthController(config);

  router.get('/health', controller.getHealth);

  return router;
}

module.exports = {
  createHealthRouter,
};
