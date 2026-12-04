const crypto = require('crypto');

/**
 * Attach a request ID and log structured request completion metadata.
 * @param {import('pino').Logger} logger
 */
function createRequestLogger(logger) {
  return function requestLogger(req, res, next) {
    const startedAt = process.hrtime.bigint();
    const requestId = req.get('x-request-id') || crypto.randomUUID();

    req.id = requestId;
    req.log = logger.child({ requestId });
    res.setHeader('X-Request-Id', requestId);

    res.on('finish', () => {
      const durationMs = Number(process.hrtime.bigint() - startedAt) / 1e6;
      req.log.info(
        {
          method: req.method,
          path: req.originalUrl,
          statusCode: res.statusCode,
          durationMs: Number(durationMs.toFixed(2)),
        },
        'HTTP request completed'
      );
    });

    next();
  };
}

module.exports = {
  createRequestLogger,
};
