# Order Import Backend

Scalable Node.js + Express backend for ingesting large CSV order datasets (~10,000+ rows), archiving raw files in Google Cloud Storage (GCS) using Application Default Credentials (ADC), streaming and validating rows in bounded memory, and persisting orders across a sharded PostgreSQL setup with global `order_id` uniqueness coordination.

---

## 1. Project Overview & Requirements

Core assessment capabilities implemented:
- **`POST /upload-orders`:** Accepts a multipart CSV file, streams the raw file to GCS via ADC while concurrently stream-parsing and validating rows, routes valid orders by `customer_id`, persists them in bounded transactional batches across PostgreSQL shards, and records row-level validation errors in the control database.
- **Read APIs:** `GET /orders/:orderId` (O(1) single-shard lookup via `order_registry`), `GET /orders?customerId=...` (single-shard paginated query), `GET /imports/:id` (import lifecycle & counters), and `GET /health` (liveness).
- **Zero full-file buffering:** Uses `busboy` + coordinated lockstep stream fan-out (`streamFanout.js`) + `csv-parse` async iteration (`for await`) so HTTP socket, GCS upload, and PostgreSQL batching stay memory-bounded.
- **No hardcoded secrets or 2-shard limits:** Uses GCP ADC (no service-account JSON keys) and supports `1..N` physical PostgreSQL shards via `SHARD_URLS`.

---

## 2. Architecture & Request Flow

```text
Client (multipart/form-data + Bearer dev token)
  │
  ▼
Express App (src/app.js)
  ├─ GET /health                         ──▶ Liveness check
  ├─ GET /dev/me                         ──▶ Dev-only identity check (disabled in production)
  ├─ GET /imports/:id                    ──▶ orders_control.imports
  ├─ GET /orders?customerId=...          ──▶ shardRouter(customer_id) ──▶ single shard DB
  ├─ GET /orders/:orderId                ──▶ order_registry ──▶ single shard DB
  └─ POST /upload-orders (Busboy stream)
       │
       ▼
  orderImportService (creates PROCESSING import row in orders_control)
       │
       ▼
  fanOutReadableStream (lockstep backpressure + bidirectional failure abort)
       ├─▶ gcsAdapter.uploadStream()     ──▶ GCS Bucket (ADC, write-only IAM)
       └─▶ processOrderCsvStream()       ──▶ csv-parse + row/header validators
             ├─▶ Valid batch (<= BATCH_SIZE)
             │     ├─▶ shardRouter.resolveOrderTarget(customer_id)
             │     ├─▶ orderRegistryRepository.claimOrders (PENDING + claim_token)
             │     ├─▶ Per-shard TX: BEGIN -> INSERT ... UNNEST ON CONFLICT DO NOTHING -> COMMIT
             │     └─▶ confirmCommittedOrders (COMMITTED) or releasePendingClaims on rollback
             └─▶ Invalid batch (<= ERROR_BATCH_SIZE)
                   └─▶ importRepository.insertImportErrors() (orders_control.import_errors)
```

### Project Layout
```text
src/
  app.js                                 # Express app factory (testable without listening)
  server.js                              # Composition root, HTTP server, graceful shutdown
  config/env.js                          # Zod environment parsing and requirement guards
  controllers/                           # health, orderUpload, orderRead, importRead
  routes/                                # Express route definitions
  middlewares/                           # requestLogger, errorHandler, devAuth (dev-only)
  infrastructure/
    gcs/                                 # ADC streaming GCS adapter + smoke test
    postgres/                            # N-shard pg.Pool manager, SQL migrator, seeders
  modules/
    imports/                             # importRepository, csvOrderProcessor, validationErrorCollector, orderImportService
    orders/                              # orderRegistryRepository, orderRepository
    shards/                              # hasher (SHA-256), shardRegistryRepository, shardRouter (TTL cache)
    users/                               # userRepository (dev-only auth lookup)
  validators/                            # headerNormalizer, orderNormalizer, orderRowValidator
  utils/                                 # logger (Pino + redaction), streamFanout
database/migrations/
  control/                               # 001..005 SQL migrations for orders_control
  shards/                                # 001 SQL migration applied to all order shards
scripts/benchmark10k.js                  # Live 10,000-row HTTP end-to-end benchmark
samples/smoke-orders.csv                 # Small sample CSV
postman_collection.json                  # Ready-to-import Postman collection
tests/                                   # 17 unit & integration test suites
Dockerfile
compose.yaml
.env.example
```

---

## 3. Prerequisites & Installation

- **Node.js** `>= 22` (verified on `v22.16.0`)
- **npm**
- **Docker Desktop / Docker Engine + Docker Compose** (verified on Docker `29.10.1`, Compose `v5.8.1`)
- **Google Cloud CLI (`gcloud`)** authenticated locally for GCS access

Install dependencies from a clean checkout:
```bash
git clone <your-repo-url>
cd Assessment
npm install
```

---

## 4. Environment Variables

Copy `.env.example` to `.env` (`.env` is gitignored; **never** commit `.env` or credential files):

```bash
cp .env.example .env
```
*(Windows PowerShell: `Copy-Item .env.example .env`)*

| Variable | Description | Default / Example |
| :--- | :--- | :--- |
| `NODE_ENV` | `development`, `test`, or `production` | `development` |
| `PORT` | HTTP server port | `3000` |
| `LOG_LEVEL` | Pino level (`fatal`..`trace`, `silent`) | `info` |
| `SERVICE_NAME` | Service label in logs and `/health` | `order-import-service` |
| `GCP_PROJECT_ID` | Google Cloud project ID | *(required for GCS)* |
| `GCS_BUCKET_NAME` | Target GCS bucket name | *(required for GCS)* |
| `ADC_CREDENTIALS_PATH` | Host path to local ADC JSON for Docker read-only bind mount | `~/.config/gcloud/application_default_credentials.json` |
| `VIRTUAL_SHARD_COUNT` | Fixed virtual shard count (`V`) | `64` |
| `SHARD_REGISTRY_CACHE_TTL_MS` | In-memory registry cache TTL (ms) | `30000` |
| `BATCH_SIZE` | Valid rows per DB batch | `500` |
| `ERROR_BATCH_SIZE` | Invalid rows per `import_errors` batch | `500` |
| `MAX_UPLOAD_BYTES` | Maximum multipart CSV size in bytes | `52428800` (50 MB) |
| `CONTROL_DB_*` / `SHARD_*_DB_*` | Container DB names, users, passwords, and host ports (`55432`, `55433`, `55434`) | See `.env.example` |
| `CONTROL_DATABASE_URL` | PostgreSQL URL for `orders_control` | `postgres://...localhost:55432/orders_control` |
| `SHARD_URLS` | Comma-separated `<physical_shard_id>=<postgres_url>` pairs for any `N` shards | `shard_1=...,shard_2=...` |
| `PG_POOL_MAX` / `PG_*_TIMEOUT_MS` | `pg.Pool` tuning | `10` / `30000` / `5000` |
| `DEV_AUTH_TOKEN` | Development-only Bearer token (forbidden in `production`) | Set locally in `.env` |
| `DEV_AUTH_USER_ID` | UUID of seeded dev admin user | `00000000-0000-4000-8000-000000000001` |

---

## 5. Google Cloud ADC Setup

1. Authenticate local Application Default Credentials (no service-account JSON key files in Git):
   ```bash
   gcloud auth application-default login
   ```
2. On Windows, `gcloud` writes ADC credentials to:
   `%APPDATA%\gcloud\application_default_credentials.json`
   *(Example for `.env` `ADC_CREDENTIALS_PATH`: `C:/Users/<your-user>/AppData/Roaming/gcloud/application_default_credentials.json`)*
3. On Linux/macOS:
   `~/.config/gcloud/application_default_credentials.json`
4. Inside `Dockerfile` / `compose.yaml`:
   - No `.env` or credential file is copied into the Docker image (`.dockerignore` excludes them).
   - `compose.yaml` mounts `ADC_CREDENTIALS_PATH` **read-only** (`:ro`) to `/run/secrets/adc/application_default_credentials.json` and sets `GOOGLE_APPLICATION_CREDENTIALS` inside the `app` container.
   - Note: This Docker mount is strictly for **local development**; in production GCP (Cloud Run / GKE), use **Workload Identity / attached service accounts** instead of mounted user ADC files.

---

## 6. GCS Bucket IAM Requirements

- Set `GCP_PROJECT_ID` and `GCS_BUCKET_NAME` in `.env`.
- Minimal bucket IAM role required: **`roles/storage.objectCreator`** (Storage Object Creator).
- The GCS adapter (`src/infrastructure/gcs/gcsAdapter.js`) initializes `new Storage({ projectId })` using ADC and uses write-only streaming (`createWriteStream({ resumable: false })`). It **never** attempts to read, list, or delete objects from GCS.
- Smoke-test real ADC upload directly:
  ```bash
  npm run smoke:gcs
  ```

---

## 7. PostgreSQL & Full-Stack Docker Setup

`compose.yaml` runs four services with health checks and persistent volumes:
- `postgres-control` (`orders_control`, host port `55432` to avoid colliding with a host PostgreSQL on `5432`)
- `postgres-shard-1` (`orders_shard_1`, host port `55433`)
- `postgres-shard-2` (`orders_shard_2`, host port `55434`)
- `app` (Node.js 22 Alpine container running as non-root `USER node`, port `3000`, `depends_on` all 3 DBs healthy)

Start PostgreSQL databases only (for local Node.js development & `npm test`):
```bash
docker compose up -d --wait postgres-control postgres-shard-1 postgres-shard-2
```

Or build and start the entire 4-container stack:
```bash
docker compose up -d --build --wait
docker compose ps
```

---

## 8. Migration & Seed Commands

Run all control and shard SQL migrations idempotently:
```bash
npm run migrate
```
Seed the development-only admin user (`DEV_AUTH_USER_ID`) and initial virtual-shard mappings (`0 .. VIRTUAL_SHARD_COUNT - 1` distributed evenly across all shards in `SHARD_URLS`):
```bash
npm run seed:dev
npm run seed:shards
```
*(If running migrations/seeds inside Docker against the compose network instead of localhost: `docker compose exec app npm run migrate`, etc.)*

---

## 9. Starting the Application

- **Local Node.js:**
  ```bash
  npm start       # or `npm run dev` with node --watch
  ```
- **Docker Compose:**
  ```bash
  docker compose up -d --build --wait
  ```
Verify health:
```bash
curl http://localhost:3000/health
```

---

## 10. Development Authentication

- Bearer authentication (`src/middlewares/devAuth.js`) is **development-only** and throws at startup if `NODE_ENV=production`.
- Requests must pass `Authorization: Bearer <DEV_AUTH_TOKEN>`. Tokens are checked via SHA-256 + `crypto.timingSafeEqual`, and `DEV_AUTH_USER_ID` is verified active (`is_active = TRUE`) in `orders_control.users`.
- Application `users.id` is separate from order `customer_id`.
- Verify identity:
  ```bash
  curl -H "Authorization: Bearer YOUR_DEV_AUTH_TOKEN" http://localhost:3000/dev/me
  ```

---

## 11. API Endpoints & Examples

A ready-to-import Postman collection is included at [postman_collection.json](file:///d:/Assessment/postman_collection.json).

### `GET /health` *(public)*
```json
{
  "status": "ok",
  "service": "order-import-service",
  "environment": "development",
  "uptimeSeconds": 12.4,
  "timestamp": "2026-12-03T15:20:00.000Z"
}
```

### `POST /upload-orders` *(multipart field: `file`)*
```bash
curl -X POST http://localhost:3000/upload-orders \
  -H "Authorization: Bearer YOUR_DEV_AUTH_TOKEN" \
  -F "file=@samples/smoke-orders.csv;type=text/csv"
```
Response (`201 Created`):
```json
{
  "importId": "c1798829-2dd0-489b-88e7-9e28769bed1e",
  "status": "COMPLETED_WITH_ERRORS",
  "totalRows": 10000,
  "validRows": 9990,
  "invalidRows": 10,
  "insertedRows": 9985,
  "duplicateRows": 5,
  "gcsBucket": "order-import-files-harsh-2026",
  "gcsObjectPath": "imports/c1798829-2dd0-489b-88e7-9e28769bed1e/2026-12-03T15-22-41-278Z-benchmark.csv",
  "sampleErrors": [],
  "droppedSampleCount": 0
}
```

### `GET /imports/:id`
```bash
curl -H "Authorization: Bearer YOUR_DEV_AUTH_TOKEN" \
  http://localhost:3000/imports/<importId>
```

### `GET /orders/:orderId`
Looks up the physical shard via `orders_control.order_registry` and queries only that shard (`404` if missing or still `PENDING` without a committed row):
```bash
curl -H "Authorization: Bearer YOUR_DEV_AUTH_TOKEN" \
  http://localhost:3000/orders/550e8400-e29b-41d4-a716-446655440001
```

### `GET /orders?customerId=...&limit=20&offset=0`
Routes strictly by `customer_id`, ordered by `order_date DESC, order_id ASC`, with `limit` (`1..100`) and `offset`:
```bash
curl -H "Authorization: Bearer YOUR_DEV_AUTH_TOKEN" \
  "http://localhost:3000/orders?customerId=cust_1001&limit=20&offset=0"
```

---

## 12. CSV Format & Validation Rules

- **Format:** `.csv` (UTF-8, BOM stripped automatically).
- **Required headers:** `order_id`, `customer_id`, `order_date`, `order_amount` (also accepts the assessment prompt's `order_amout` alias, while rejecting duplicate canonical headers), `status`.
- **Field validation:**
  - `order_id`, `customer_id`: non-empty trimmed strings.
  - `order_date`: valid timestamp (with calendar rollover protection, e.g. rejects `2026-02-30`), stored as `TIMESTAMPTZ` UTC.
  - `order_amount`: pure string decimal validation (`NUMERIC(12, 2)`, non-negative, max 10 integer digits and 2 decimal places)—**never** passed through JS floating-point arithmetic.
  - `status`: normalized uppercase against configurable allowed set (`PENDING`, `PROCESSING`, `PAID`, `SHIPPED`, `DELIVERED`, `COMPLETED`, `CANCELLED`, `REFUNDED`, `FAILED`).
- **Error separation:** File-level errors (`EMPTY_FILE`, `MISSING_CSV_HEADERS`, `DUPLICATE_CSV_HEADERS`, `MALFORMED_CSV`, `FILE_TOO_LARGE`, `UNSUPPORTED_FILE_TYPE`) abort the request; row-level validation errors are recorded in `import_errors` in bounded batches while valid rows proceed.

---

## 13. Shard Routing & Virtual Shard Registry

- **Shard key:** `customer_id`. Keeps a customer's orders colocated so `GET /orders?customerId=...` is a single-shard query.
- **Pipeline:** `customer_id` → SHA-256 (`uint32BE % VIRTUAL_SHARD_COUNT`) → `virtual_shard_id` → TTL-cached `orders_control.shard_registry` → `physical_shard_id` → `poolManager.getShardPool(physical_shard_id)`.
- **Status enforcement:** `ACTIVE` (reads & writes), `READ_ONLY` (reads only), `MIGRATING` & `INACTIVE` (rejected explicitly).
- **Extensibility:** Adding `shard_3` or `shard_4` requires only updating `SHARD_URLS`, running `npm run migrate`, migrating selected virtual shards, and updating `shard_registry`—without changing the customer hash algorithm.

---

## 14. Global `order_id` Uniqueness

Because routing uses `customer_id`, shard-local `PRIMARY KEY (order_id)` alone cannot prevent the same `order_id` from being inserted onto two different shards under two different `customer_id`s.

To preserve `customer_id` sharding while enforcing global `order_id` uniqueness without Redis/Kafka or false 2PC claims:
- `orders_control.order_registry` coordinates a **claim (`PENDING`, owned by `(import_id, claim_token)`) → per-shard transaction (`BEGIN ... COMMIT`) → confirm (`COMMITTED`)** protocol.
- Concurrent imports racing on the same `order_id` are serialized by `PRIMARY KEY (order_id)` and `FOR UPDATE OF r` joined with `imports.status`; an active `PROCESSING` claim is never stolen or double-inserted.
- Duplicate `order_id`s (within a batch, across batches, across imports, or across different customers/shards) are skipped idempotently and counted in `duplicate_rows`.

---

## 15. Import Failure & Retry Semantics

- **Partial multi-shard failure:** Each physical shard batch commits in its own PostgreSQL transaction (no distributed 2PC across separate instances). If `shard_1` commits and `shard_2` fails, `shard_2` rolls back and `releasePendingClaims()` deletes `shard_2`'s `PENDING` claims (scoped strictly by `(import_id, claim_token)`), while `imports` records `FAILED` with accurate partial counters. Re-uploading the same CSV skips `shard_1`'s `COMMITTED` rows and inserts `shard_2`'s missing rows.
- **Crash reconciliation:** Orphaned `PENDING` claims whose owning import is no longer `PROCESSING` are checked against their recorded shard on retry—promoted to `COMMITTED` if present on the shard, or reclaimed via CAS if absent.
- **GCS `resumable: false` (`uploadType=multipart`):** Mid-stream aborts before the multipart POST closes do not finalize a visible object in GCS. If the GCS multipart POST finishes before a downstream shard DB error occurs, the uploaded CSV remains archived in GCS alongside the `FAILED` import record (since `roles/storage.objectCreator` is write-only).

---

## 16. Testing & 10,000-Row Benchmark Results

Run the full test suite:
```bash
npm test
```
Run the live 10,000-row HTTP end-to-end benchmark (against running server + real GCS + PostgreSQL shards):
```bash
npm run benchmark:10k
```

**Observed 10,000-row live Docker benchmark (`http://127.0.0.1:3000`):**
- **Input:** `10,000` rows (`672,890` bytes: `9,985` valid unique + `10` invalid + `5` duplicates including cross-customer)
- **End-to-end latency:** **`3,914.6 ms`** (**`2,554.6 rows/sec`**) warm, and **`28,862 ms`** (**`346.5 rows/sec`**) on cold first request immediately after `docker compose down -v` (includes initial ADC OAuth token exchange, TLS handshake, and cold PostgreSQL buffers)
- **Shard split:** `shard_1: 2,371`, `shard_2: 7,614` (`9,985` inserted, `5` duplicates, `10` invalid)
- **Status:** `COMPLETED_WITH_ERRORS`, verified via `GET /imports/:id`, `GET /orders/:orderId`, and `GET /orders?customerId=...` (`200 OK`)

---

## 17. Known Limitations & Production Considerations

- **No global distributed 2PC:** Control DB (`order_registry`, `imports`) and shard DB transactions are independent PostgreSQL ACID transactions coordinated with claim/confirm/compensate and retry reconciliation.
- **Synchronous request lifecycle:** `POST /upload-orders` streams synchronously (~3.9s for 10,000 rows). For much larger files (e.g., 1M+ rows), moving ingestion to a background worker (`QUEUED` → `202 Accepted`) with `FOR UPDATE SKIP LOCKED` is a straightforward next step.
- **Write-only GCS IAM:** Because `roles/storage.objectCreator` cannot delete objects, CSVs uploaded before a downstream DB error remain in GCS unless cleaned up by a bucket lifecycle policy.
- **Online resharding:** Adding physical shards and remapping `shard_registry` is supported structurally, but automated live data movement / CDC cutover is not implemented.
- **Development-only auth:** Replace `devAuthMiddleware` with real JWT/OIDC verification before deploying to production (`NODE_ENV=production` refuses `devAuth`).
