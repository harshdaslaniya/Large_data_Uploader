const express = require('express');
const { createImportReadController } = require('../controllers/importReadController');

/**
 * Register import inspection routes (`GET /imports/:id`).
 * @param {{
 *   importRepository: ReturnType<import('../modules/imports/importRepository').createImportRepository>,
 *   authMiddleware?: import('express').RequestHandler
 * }} deps
 */
function createImportReadRouter({ importRepository, authMiddleware }) {
  const router = express.Router();
  const controller = createImportReadController({ importRepository });

  if (authMiddleware) {
    router.get('/imports/:id', authMiddleware, controller.getImportById);
  } else {
    router.get('/imports/:id', controller.getImportById);
  }

  return router;
}

module.exports = {
  createImportReadRouter,
};
