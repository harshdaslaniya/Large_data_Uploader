---
name: order-import-assessment
description: >-
  Use this skill when designing, implementing, reviewing, or testing the Node.js,
  PostgreSQL, and Google Cloud Storage (ADC) order-import backend engineering assessment
  in this workspace.
---

# Order Import Backend Engineering Assessment

## 1. Mission and source of truth

Build the backend defined in [references/assessment-spec.md](./references/assessment-spec.md). The required stack is **Node.js**, **PostgreSQL**, and **Google Cloud Platform (GCS with ADC)** within a 24-hour assessment scope.

The system must:
1. Accept an orders file (~10,000 records) via `POST /upload-orders`.
2. Stream and upload the original file to Google Cloud Storage (GCS) using ADC, without loading the full file into memory.
3. Parse and validate records using streaming, handling invalid rows gracefully without losing valid records.
4. Persist valid orders in PostgreSQL using batch inserts, transactions, and application-level sharding with explicit shard routing.
5. Provide meaningful error handling and structured logging.
6. Deliver source code, SQL schema/migrations, `.env.example`, and a `README.md` covering setup, ADC configuration, sharding strategy, and design decisions/trade-offs.

Order fields defined by the assessment:
- `order_id` (`String / UUID`)
- `customer_id` (`String`)
- `order_date` (`Timestamp` -> PostgreSQL `TIMESTAMPTZ`)
- `order_amount` (`Decimal` -> PostgreSQL `NUMERIC`; note the assessment prompt spells this `order_amout` — normalize/accept `order_amount` and optionally alias `order_amout` in CSV header validation so test inputs using either spelling succeed)
- `status` (`String`)

Distinguish clearly between:
- **Required:** explicitly mandated by [references/assessment-spec.md](./references/assessment-spec.md).
- **Chosen design:** an implementation decision that satisfies a requirement (e.g., CSV format, `customer_id` virtual sharding, sync vs. async processing).
- **Optional enhancement / Bonus:** e.g., `GET /orders/:orderId`, `GET /orders?customerId=`, background workers/queues, retries, Docker Compose, health/metrics endpoints, unit/integration tests.

## 2. Non-negotiable project rules

- Use **Node.js**, **PostgreSQL**, and **GCP Cloud Storage** (not AWS S3).
- Authenticate to GCP using **Application Default Credentials (ADC)**.
- Never commit ADC files, service-account private keys, `.env`, access tokens, or other secrets.
- Never hardcode a fixed 2-shard rule like `customer_id % 2` as the permanent placement strategy, and do not assume exactly two physical shards are mandated.
- Do not create one PostgreSQL instance per customer.
- Do not add Redis, Kafka, Kubernetes, microservices, a frontend, or full JWT/login auth unless explicitly required or requested.
- Do not describe automatic provisioning or online resharding as implemented unless actually built, tested, and documented.
- Work in small milestones, test each milestone, report files/commands/results, and stop for user approval.

## 3. Proposed architecture

Use a modular Node.js backend with clear separation of concerns:

1. **HTTP/API layer** — validates request shape, streams the multipart upload, and invokes upload/import services.
2. **GCS storage adapter** — streams the file to/from GCS using ADC and returns bucket/object metadata.
3. **Import/control persistence** — records import metadata, lifecycle status, row counters, and validation errors.
4. **Processing layer** — streams/parses CSV rows, validates/normalizes each record, and batches valid rows.
5. **Shard routing layer** — resolves a shard key to a virtual shard and maps virtual shards to physical PostgreSQL pools.
6. **Order repositories** — execute parameterized, batched, transactional PostgreSQL writes and reads.
7. **Worker/queue layer (Bonus)** — if async processing is chosen, processes queued imports and retries safely.

A deployment topology may use one control/coordination database (or control tables) plus one or more order shard databases. Keep the distinction between coordination metadata and order shards explicit.

### Core vs. Bonus Execution Flow

- **Synchronous streaming flow (satisfies core requirement):**
  1. Receive `POST /upload-orders` multipart request without buffering the whole file in RAM (e.g., `busboy` streaming directly to GCS `createWriteStream()` or a bounded temp disk file).
  2. Create an import record (`UPLOADING`) and stream-upload the original file to GCS using ADC.
  3. Stream-parse the file (from GCS `createReadStream()` or the temp stream), validate each row, and collect/persist row-level errors in bounded batches.
  4. Route valid rows to their target order shard and insert in configurable, transactional batches (`INSERT ... ON CONFLICT`).
  5. Update import counters and terminal status (`COMPLETED`, `PARTIALLY_COMPLETED`, or `FAILED`) and return the processing summary (`200`/`201`).
- **Asynchronous worker flow (Bonus):**
  - Steps 1–2 store the file in GCS, mark the import `QUEUED`, and return `202 Accepted` with `import_id`; a worker claims the job (`PROCESSING`), runs steps 3–5, and updates counters/status for polling via `GET /imports/:id`.

## 4. Sharding design

### 4.1 Shard key and query trade-offs
- **Recommended shard key:** `customer_id`. It colocates a customer's orders on one shard and makes `GET /orders?customerId=` a single-shard query.
- **Important trade-off for `GET /orders/:orderId`:** Because `GET /orders/:orderId` does not include `customer_id`, sharding by `customer_id` requires either:
  1. A scatter-gather query across active order shards, or
  2. A lightweight `order_id -> customer_id / virtual_shard_id` lookup table in the control plane, or
  3. Choosing `order_id` as the shard key instead (which reverses the trade-off: `GET /orders/:orderId` becomes single-shard while `GET /orders?customerId=` becomes scatter-gather).
- Document the chosen shard key, query patterns, and cross-shard trade-offs explicitly in `README.md`.

### 4.2 Virtual shards and physical databases
Use a deterministic hash of the shard key (`customer_id`) to compute a **virtual shard ID**, then resolve that virtual shard through a registry to a physical PostgreSQL database:

`customer_id -> deterministic hash (e.g. FNV-1a / SHA-256 mod V) -> virtual_shard_id -> shard registry -> physical database`

- Choose a fixed virtual-shard count (`V`, e.g. `64` or `128`) in configuration/schema metadata.
- Adding a physical database only requires migrating selected virtual shards and updating the registry—not changing the hash function.
- Changing `V` itself requires a planned migration; document this clearly.

### 4.3 Registry metadata
A shard registry should track:
- `virtual_shard_id`
- `physical_shard_id` (named pool key, never raw passwords)
- `status` (`ACTIVE`, `MIGRATING`, `READ_ONLY`, `INACTIVE`)
- `mapping_version` / `generation`
- timestamps

Cache registry mappings in the application with a version/TTL refresh strategy rather than querying the control DB for every row.

### 4.4 Configurable physical shard count
- The number of physical order databases must be configurable via environment/config (never hardcoded to 2 or branched with a ternary).
- Using 2 local order databases in Docker Compose is a clean local demonstration of a configurable multi-shard topology, not a fixed limit.

### 4.5 Centralized routing interface
Keep shard selection out of controllers and CSV parsers behind one routing module, e.g.:
- `getVirtualShardId(customerId)`
- `resolvePhysicalShard(virtualShardId)`
- `getOrderShardPool(customerId)`

Validate the shard key before routing and test hash determinism with fixed test vectors.

### 4.6 Resharding boundaries
Do not implement naive dual writes and claim they are atomic across PostgreSQL instances. Unless online resharding is actually built and tested, document the copy + CDC/cutover + checksum verification workflow in `README.md` as designed future capability rather than implemented behavior.

## 5. PostgreSQL data model

Design SQL schemas/migrations before writing controllers. Represent:
- `imports` (lifecycle status, GCS metadata, counters, timestamps, error summary)
- `orders` on each order shard (`order_id`, `customer_id`, `order_date`, `order_amount`, `status`, `import_id`, `created_at`)
- `import_errors` (row number, raw/sanitized identifier, error reason) if storing row errors in DB
- `shard_registry` (virtual-to-physical shard mappings)

Column type guidelines:
- `order_id`: `UUID` or `VARCHAR`/`TEXT` matching input contract (document if UUIDs vs. arbitrary strings are expected).
- `customer_id`: `VARCHAR`/`TEXT` with index for customer queries.
- `order_date`: `TIMESTAMPTZ` (parsed as UTC / ISO-8601).
- `order_amount`: `NUMERIC(12, 2)` (or appropriate precision), never floating point.
- `status`: constrained `TEXT` with `CHECK` constraint or `ENUM`.

Document uniqueness boundaries: `UNIQUE (order_id)` per shard does not enforce global uniqueness across shards unless routed by `order_id` or backed by a global index. Cross-database foreign keys between control DB and independent shard DBs are not supported in PostgreSQL.

## 6. Import lifecycle, batching, and reliability

Suggested state machine: `UPLOADING` -> (`UPLOAD_FAILED` | `QUEUED` | `PROCESSING`) -> (`COMPLETED` | `PARTIALLY_COMPLETED` | `FAILED`).

- Track clear, non-overlapping counters: `total_rows`, `valid_rows`, `invalid_rows`, `inserted_rows`.
- Update progress per batch, not per row.
- Use parameterized multi-row batch `INSERT`s inside transactions per shard batch (`BEGIN` ... `INSERT ... ON CONFLICT DO NOTHING` ... `COMMIT`), with configurable batch size (e.g., 500–1,000 rows).
- If implementing a background worker (Bonus), a PostgreSQL-backed queue using `FOR UPDATE SKIP LOCKED` plus retry counts and stale-lease recovery avoids needing external queue infrastructure.

## 7. File parsing, upload streaming, and validation

- **Chosen format:** **CSV** (selected from the assessment's "CSV or Excel" choice so the entire pipeline streams cleanly with bounded memory).
- **No full-file buffering:** Stream the HTTP multipart upload directly (e.g., `busboy` piping to GCS `createWriteStream()` or a bounded temp file; never `multer.memoryStorage()`), and stream-parse CSV rows (`csv-parse` or `fast-csv`).
- Validate headers (supporting `order_amount` and optionally aliasing `order_amout`), required fields, types, ISO timestamps, positive/non-negative `NUMERIC` amounts, and allowed `status` values.
- Distinguish row-level validation failures (log/record and skip) from fatal file-level failures (missing headers, unreadable/corrupt stream, empty file).
- Bound in-memory error buffers and avoid logging sensitive payloads.

## 8. GCS and ADC

Use `@google-cloud/storage` with default ADC discovery (`new Storage({ projectId })` without hardcoded key paths).

- **Local setup:** `gcloud auth application-default login`, minimal bucket IAM (`roles/storage.objectCreator` + `roles/storage.objectViewer` or `roles/storage.objectAdmin` on the target bucket), project/bucket set via `.env`.
- **Docker:** Mount local ADC read-only and set `GOOGLE_APPLICATION_CREDENTIALS` inside the container only to that mounted path (note Windows `%APPDATA%\gcloud\application_default_credentials.json` vs. Linux/macOS `~/.config/gcloud/application_default_credentials.json` in `README.md`). Never bake credentials into images or git.
- Store unique GCS object names (`imports/<import_id>/<timestamp>-<filename>`), bucket name, original filename, byte size, and content type.

## 9. API scope

### Required
- `POST /upload-orders` — accepts the CSV upload (document multipart field name, e.g., `file`), uploads to GCS, parses/validates, stores in PostgreSQL shards, and returns processing status/summary (`200`/`201` sync, or `202` + `import_id` if async worker is used).

### Optional (Bonus)
- `GET /orders/:orderId` — fetch a single order by ID (document lookup/scatter-gather strategy).
- `GET /orders?customerId=` — fetch orders for a customer from their target shard.
- `GET /imports/:id` & `GET /imports/:id/errors` — inspect async import progress and failed rows.
- `GET /health` — liveness/readiness check (DB pools + config).

## 10. Docker, documentation, and repository hygiene

Include `.gitignore`, `.env.example`, SQL migrations/schemas, and (for Bonus) `Dockerfile` + `compose.yaml` with service health checks.

`README.md` must cover:
1. Prerequisites, `.env.example` variables, and setup/run instructions.
2. SQL schema/migration execution.
3. Google ADC setup (local + Docker notes) and GCS bucket/IAM setup.
4. Chosen sharding strategy, virtual-shard routing, and cross-shard query behavior.
5. Design decisions and trade-offs (CSV choice, sync vs. async, shard key vs. `GET /orders/:orderId`, batch size, idempotency, known limitations).
6. How to test `POST /upload-orders` with a ~10,000-row sample CSV.

## 11. Testing and observability

Add tests covering:
- Hash determinism and shard routing across variable physical shard counts
- Registry resolution and inactive/unknown shard handling
- CSV header validation (including `order_amount` / `order_amout`) and row validation
- Streaming parser behavior on malformed/empty files
- Transactional batch insertion, rollback, and duplicate/idempotent handling
- GCS upload failure and DB failure paths (unit-mocked GCS + real PostgreSQL integration tests + documented real-GCS ADC smoke test)

Use structured logs (`importId`, `batchNumber`, `shardId`, upload start/end, failed record counts) without leaking secrets.

## 12. Suggested project layout

```text
src/
  app.js
  server.js
  config/
  routes/
  controllers/
  middlewares/
  modules/
    imports/
    orders/
    shards/
  infrastructure/
    gcs/
    postgres/
  validators/
  utils/
database/
  migrations/
tests/
Dockerfile
compose.yaml
.dockerignore
.gitignore
.env.example
README.md
```

## 13. Milestone workflow

Work one milestone at a time; inspect files, implement, run tests, report exact results, and wait for user approval before proceeding:
1. Requirement audit & project initialization (`package.json`, config/env validation, health endpoint, `.env.example`, `.gitignore`, README skeleton).
2. PostgreSQL setup, schemas/migrations, and multi-pool connectivity.
3. GCS ADC adapter and upload smoke test.
4. Shard routing layer (deterministic hash, virtual shard registry, pool manager) + unit tests.
5. Streaming multipart upload + CSV parser + row validator + tests.
6. Batched, transactional, idempotent order persistence across shards + `POST /upload-orders` integration.
7. Optional bonus endpoints (`GET /orders/:orderId`, `GET /orders?customerId=`, `/imports/:id`), worker queue if chosen, Docker Compose, and final `README.md` + 10k-row verification.

## 14. Definition of done

Verify before finishing:
- ~10,000-row CSV uploads cleanly via `POST /upload-orders`.
- Original file is stored in GCS via ADC with zero committed secrets.
- Upload and CSV parsing stream without loading the full file into memory.
- Valid orders route to the right PostgreSQL shard and insert in transactional batches.
- Invalid rows are handled gracefully and logged/recorded accurately.
- Schema/migrations, `.env.example`, tests, and `README.md` work from a clean clone and accurately reflect implemented vs. future-designed features.
