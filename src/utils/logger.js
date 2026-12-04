const pino = require('pino');

const REDACTED_FIELDS = [
  'req.headers.authorization',
  'req.headers.cookie',
  '*.password',
  '*.token',
  '*.secret',
  '*.privateKey',
  '*.private_key',
  '*.credentials',
  '*.redisUrl',
  'redisUrl',
  'REDIS_URL',
  'GOOGLE_APPLICATION_CREDENTIALS',
];

/**
 * Create a structured JSON logger with secret redaction enabled.
 * @param {{ level?: string, service?: string, environment?: string }} [options]
 */
function createLogger(options = {}) {
  const {
    level = process.env.LOG_LEVEL || 'info',
    service = process.env.SERVICE_NAME || 'order-import-service',
    environment = process.env.NODE_ENV || 'development',
  } = options;

  return pino({
    level,
    base: {
      service,
      env: environment,
    },
    redact: {
      paths: REDACTED_FIELDS,
      censor: '[REDACTED]',
    },
    timestamp: pino.stdTimeFunctions.isoTime,
  });
}

module.exports = {
  createLogger,
};
