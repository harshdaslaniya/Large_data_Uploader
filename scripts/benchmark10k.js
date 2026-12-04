const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { loadEnv, requireDatabaseConfig, requireDevAuthConfig } = require('../src/config/env');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');

/**
 * Generate a 10,000-row CSV (9,985 valid + 10 invalid + 5 duplicates including cross-customer),
 * upload it to the running HTTP server (`POST /upload-orders` -> 202 Accepted), poll `GET /imports/:id`
 * until the background BullMQ worker completes, verify Read APIs, and report exact measured timings.
 */
async function pollImportUntilTerminal(baseUrl, importId, headers, { timeoutMs = 60000, intervalMs = 100 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await fetch(`${baseUrl}/imports/${importId}`, { headers });
    const body = await res.json();
    if (!res.ok) {
      throw new Error(`Polling GET /imports/${importId} failed (${res.status}): ${JSON.stringify(body)}`);
    }

    if (
      body.status === 'COMPLETED' ||
      body.status === 'COMPLETED_WITH_ERRORS' ||
      body.status === 'FAILED' ||
      body.status === 'UPLOAD_FAILED'
    ) {
      return { res, body };
    }

    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }

  throw new Error(`Timed out after ${timeoutMs}ms waiting for import ${importId} to finish`);
}
async function main() {
  const config = loadEnv();
  const dbConfig = requireDatabaseConfig(config);
  const devAuth = requireDevAuthConfig(config);
  const baseUrl = process.env.BENCHMARK_BASE_URL || `http://127.0.0.1:${config.PORT}`;
  const cleanup = process.argv.includes('--cleanup');

  const tmpDir = path.resolve(process.cwd(), 'tmp');
  fs.mkdirSync(tmpDir, { recursive: true });
  const runTag = crypto.randomUUID().slice(0, 8);
  const csvPath = path.join(tmpDir, `benchmark-10k-${runTag}.csv`);

  const writeStream = fs.createWriteStream(csvPath, 'utf8');
  writeStream.write('order_id,customer_id,order_date,order_amount,status\n');

  const validUniqueRows = 9985;
  const invalidRowsCount = 10;
  const duplicateRowsCount = 5;
  const statuses = ['PENDING', 'PROCESSING', 'PAID', 'SHIPPED', 'COMPLETED'];

  let firstOrderId = null;
  let firstCustomerId = null;
  let sampleCrossOrderId = null;

  for (let i = 1; i <= validUniqueRows; i += 1) {
    const orderId = `bench-${runTag}-${String(i).padStart(5, '0')}`;
    const customerId = i % 2 === 0 ? `cust_1001` : `cust_${1002 + (i % 400)}`;
    const amount = `${(i % 900) + 10}.${String(i % 100).padStart(2, '0')}`;
    const status = statuses[i % statuses.length];
    const day = String((i % 28) + 1).padStart(2, '0');
    writeStream.write(`${orderId},${customerId},2026-12-${day}T10:15:00Z,${amount},${status}\n`);

    if (i === 1) {
      firstOrderId = orderId;
      firstCustomerId = customerId;
    }
    if (i === 2) {
      sampleCrossOrderId = orderId; // belongs to cust_1001 (shard_2)
    }
  }

  // 10 intentionally invalid rows
  for (let j = 1; j <= invalidRowsCount; j += 1) {
    if (j <= 4) {
      writeStream.write(`bench-${runTag}-bad-${j},cust_1001,not-a-date,19.99,PAID\n`);
    } else if (j <= 7) {
      writeStream.write(`bench-${runTag}-bad-${j},cust_1002,2026-12-01T10:00:00Z,-5.00,PAID\n`);
    } else {
      writeStream.write(`bench-${runTag}-bad-${j},cust_1001,2026-12-01T10:00:00Z,12.00,BAD_STATUS\n`);
    }
  }

  // 5 duplicate order_ids (including 2 cross-customer duplicates)
  for (let k = 1; k <= duplicateRowsCount; k += 1) {
    const dupId = k <= 2 ? sampleCrossOrderId : firstOrderId;
    const dupCust = k <= 2 ? 'cust_1002' : firstCustomerId;
    writeStream.write(`${dupId},${dupCust},2026-12-01T10:15:00Z,15.00,PAID\n`);
  }

  await new Promise((resolve, reject) => {
    writeStream.on('finish', resolve);
    writeStream.on('error', reject);
    writeStream.end();
  });

  const fileStat = fs.statSync(csvPath);
  const fileBuffer = await fs.promises.readFile(csvPath);
  const form = new FormData();
  form.append('file', new Blob([fileBuffer], { type: 'text/csv' }), `benchmark-10k-${runTag}.csv`);

  const startedNs = process.hrtime.bigint();
  const uploadRes = await fetch(`${baseUrl}/upload-orders`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${devAuth.token}`,
    },
    body: form,
  });
  const enqueueElapsedMs = Number(process.hrtime.bigint() - startedNs) / 1e6;

  const uploadBody = await uploadRes.json();
  if (!uploadRes.ok) {
    throw new Error(`Upload failed (${uploadRes.status}): ${JSON.stringify(uploadBody)}`);
  }

  const headers = { Authorization: `Bearer ${devAuth.token}` };
  const { res: importRes, body: importDetails } = await pollImportUntilTerminal(
    baseUrl,
    uploadBody.importId,
    headers
  );
  const elapsedMs = Number(process.hrtime.bigint() - startedNs) / 1e6;

  if (importDetails.status === 'FAILED' || importDetails.status === 'UPLOAD_FAILED') {
    throw new Error(
      `Background import ${uploadBody.importId} ended with ${importDetails.status}: ${importDetails.errorSummary}`
    );
  }

  const [orderByIdRes, customerOrdersRes] = await Promise.all([
    fetch(`${baseUrl}/orders/${firstOrderId}`, { headers }),
    fetch(`${baseUrl}/orders?customerId=${encodeURIComponent(firstCustomerId)}&limit=5&offset=0`, {
      headers,
    }),
  ]);

  const orderById = await orderByIdRes.json();
  const customerOrders = await customerOrdersRes.json();

  const manager = createPostgresManager(dbConfig);
  const shardCounts = {};
  try {
    for (const [shardId, pool] of manager.getAllShardPools()) {
      const countRes = await pool.query(
        'SELECT COUNT(*)::int AS cnt FROM orders WHERE import_id = $1',
        [uploadBody.importId]
      );
      shardCounts[shardId] = countRes.rows[0].cnt;
    }

    if (cleanup) {
      for (const [, pool] of manager.getAllShardPools()) {
        await pool.query('DELETE FROM orders WHERE import_id = $1', [uploadBody.importId]);
      }
      await manager.getControlPool().query('DELETE FROM imports WHERE id = $1', [uploadBody.importId]);
    }
  } finally {
    await manager.closeAll();
    fs.rmSync(csvPath, { force: true });
  }

  const rowsPerSecond = Number(((importDetails.totalRows / elapsedMs) * 1000).toFixed(1));
  console.log(
    JSON.stringify(
      {
        baseUrl,
        fileSizeBytes: fileStat.size,
        enqueueElapsedMs: Number(enqueueElapsedMs.toFixed(1)),
        elapsedMs: Number(elapsedMs.toFixed(1)),
        rowsPerSecond,
        uploadResponse: {
          httpStatus: uploadRes.status,
          importId: uploadBody.importId,
          status: uploadBody.status,
          jobId: uploadBody.jobId,
          gcsBucket: uploadBody.gcsBucket,
          gcsObjectPath: uploadBody.gcsObjectPath,
        },
        finalImport: {
          importId: importDetails.importId,
          status: importDetails.status,
          retryCount: importDetails.retryCount,
          totalRows: importDetails.totalRows,
          validRows: importDetails.validRows,
          invalidRows: importDetails.invalidRows,
          insertedRows: importDetails.insertedRows,
          duplicateRows: importDetails.duplicateRows,
        },
        shardCounts,
        readApiChecks: {
          getImportStatus: importRes.status,
          getImportState: importDetails.status,
          getOrderByIdStatus: orderByIdRes.status,
          getOrderByIdShard: orderById.shard?.physicalShardId,
          getCustomerOrdersStatus: customerOrdersRes.status,
          getCustomerOrdersReturned: customerOrders.orders?.length,
          getCustomerOrdersTotal: customerOrders.pagination?.total,
        },
        cleanedUpDb: cleanup,
      },
      null,
      2
    )
  );
}

main().catch((err) => {
  console.error('Benchmark failed:', err.message);
  process.exit(1);
});
