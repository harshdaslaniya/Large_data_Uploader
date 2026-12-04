/**
 * Operational error with explicit HTTP status code and machine-readable error code.
 */
class AppError extends Error {
  /**
   * @param {string} message
   * @param {{ statusCode?: number, code?: string, details?: unknown }} [options]
   */
  constructor(message, options = {}) {
    super(message);
    this.name = 'AppError';
    this.statusCode = options.statusCode || 500;
    this.code = options.code || 'INTERNAL_ERROR';
    this.details = options.details;
  }
}

/**
 * Handle unmatched routes with a consistent JSON 404 payload.
 */
function notFoundHandler(req, res) {
  res.status(404).json({
    error: {
      code: 'NOT_FOUND',
      message: `Route ${req.method} ${req.originalUrl} not found`,
      requestId: req.id,
    },
  });
}

/**
 * Centralized Express error handler preventing internal stack trace leaks in production.
 * @param {import('pino').Logger} logger
 * @param {string} environment
 */
function createErrorHandler(logger, environment = 'development') {
  return function errorHandler(err, req, res, _next) {
    const statusCode = err.statusCode || 500;
    const code = err.code || (statusCode >= 500 ? 'INTERNAL_ERROR' : 'REQUEST_ERROR');
    const log = req.log || logger;

    log.error(
      {
        err,
        statusCode,
        code,
        method: req.method,
        path: req.originalUrl,
      },
      'Request failed'
    );

    const isServerError = statusCode >= 500;
    const message =
      isServerError && environment === 'production'
        ? 'An unexpected internal error occurred'
        : err.message || 'An unexpected error occurred';

    res.status(statusCode).json({
      error: {
        code,
        message,
        requestId: req.id,
      },
    });
  };
}

module.exports = {
  AppError,
  notFoundHandler,
  createErrorHandler,
};
