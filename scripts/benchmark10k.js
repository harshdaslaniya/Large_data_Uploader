const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { loadEnv, requireDatabaseConfig, requireDevAuthConfig } = require('../src/config/env');
const { createPostgresManager } = require('../src/infrastructure/postgres/poolManager');

/**
 * Generate a 10,000-row CSV (9,985 valid + 10 invalid + 5 duplicates including cross-customer),
 * upload it to the running HTTP server (`POST /upload-orders`), verify Read APIs,
 * and report exact measured timings and shard counts.
 */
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
  const elapsedMs = Number(process.hrtime.bigint() - startedNs) / 1e6;

  const uploadBody = await uploadRes.json();
  if (!uploadRes.ok) {
    throw new Error(`Upload failed (${uploadRes.status}): ${JSON.stringify(uploadBody)}`);
  }

  const headers = { Authorization: `Bearer ${devAuth.token}` };
  const [importRes, orderByIdRes, customerOrdersRes] = await Promise.all([
    fetch(`${baseUrl}/imports/${uploadBody.importId}`, { headers }),
    fetch(`${baseUrl}/orders/${firstOrderId}`, { headers }),
    fetch(`${baseUrl}/orders?customerId=${encodeURIComponent(firstCustomerId)}&limit=5&offset=0`, {
      headers,
    }),
  ]);

  const importDetails = await importRes.json();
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

  const rowsPerSecond = Number(((uploadBody.totalRows / elapsedMs) * 1000).toFixed(1));
  console.log(
    JSON.stringify(
      {
        baseUrl,
        fileSizeBytes: fileStat.size,
        elapsedMs: Number(elapsedMs.toFixed(1)),
        rowsPerSecond,
        uploadResponse: {
          importId: uploadBody.importId,
          status: uploadBody.status,
          totalRows: uploadBody.totalRows,
          validRows: uploadBody.validRows,
          invalidRows: uploadBody.invalidRows,
          insertedRows: uploadBody.insertedRows,
          duplicateRows: uploadBody.duplicateRows,
          gcsBucket: uploadBody.gcsBucket,
          gcsObjectPath: uploadBody.gcsObjectPath,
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
