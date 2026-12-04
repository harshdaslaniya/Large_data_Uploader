const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { loadEnv, requireGcsConfig } = require('../../config/env');
const { createLogger } = require('../../utils/logger');
const { createGcsStorageAdapter } = require('./gcsAdapter');

/**
 * Real GCS upload smoke test using Application Default Credentials (ADC).
 * Respects write-only IAM (`roles/storage.objectCreator`): does not attempt read or delete.
 */
async function main() {
  const config = loadEnv();
  const gcsConfig = requireGcsConfig(config);
  const logger = createLogger({
    level: config.LOG_LEVEL,
    service: config.SERVICE_NAME,
    environment: config.NODE_ENV,
  });

  const samplePath = path.resolve(process.cwd(), 'samples', 'smoke-orders.csv');
  const importId = `smoke-${crypto.randomUUID()}`;
  const storageAdapter = createGcsStorageAdapter({
    ...gcsConfig,
    logger,
  });

  const fileStream = fs.createReadStream(samplePath);
  const result = await storageAdapter.uploadStream({
    importId,
    filename: path.basename(samplePath),
    contentType: 'text/csv',
    stream: fileStream,
    metadata: {
      smoke_test: 'true',
      source: 'milestone-3-adc-verification',
    },
  });

  console.log('\nGCS Smoke Upload Succeeded:');
  console.log(JSON.stringify(result, null, 2));
}

if (require.main === module) {
  main().catch((err) => {
    console.error('GCS smoke upload failed:', err.message);
    process.exit(1);
  });
}

module.exports = {
  main,
};
