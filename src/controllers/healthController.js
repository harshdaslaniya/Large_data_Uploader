/**
 * Build the health controller bound to the validated runtime configuration.
 * @param {{ SERVICE_NAME: string, NODE_ENV: string }} config
 */
function createHealthController(config) {
  return {
    getHealth(_req, res) {
      res.status(200).json({
        status: 'ok',
        service: config.SERVICE_NAME,
        environment: config.NODE_ENV,
        uptimeSeconds: Number(process.uptime().toFixed(2)),
        timestamp: new Date().toISOString(),
      });
    },
  };
}

module.exports = {
  createHealthController,
};
