# Integration Worker

Background asynchronous processing worker for the Enterprise Sync system. It consumes upload events, acquires a short-lived Redis concurrency lock, streams the referenced NDJSON file from MinIO, validates and masks records, and persists them to PostgreSQL in batches.

## Responsibilities

- Consuming file upload events from the RabbitMQ queue `tx-sync-jobs-v2`.
- Distributed concurrency locking using Redis `SET NX EX 300` + Lua compare-and-delete (`integration:tx-sync:lock:<tenantId>:<hash>`).
- Long-term job tracking and deduplication in PostgreSQL (`IntegrationJob` + partial unique index).
- Streaming NDJSON from MinIO with Node.js `readline` to keep memory usage constant.
- Runtime validation with Zod (`RawTransactionSchema`) and PII masking of account numbers.
- Transactional batch persistence via Prisma (`BATCH_SIZE` chunks).
- Poison-pill isolation, Dead Letter Queue (DLQ) routing, transient retries, graceful shutdown, and health probes.

## Message topology

```text
integration.events (topic, durable)
  └─ transaction.file.uploaded ─▶ tx-sync-jobs-v2 (durable, prefetch=1)
                                        │ on fatal / redelivered error
                                        ▼
                         integration.events.dlx (topic)
                                        └─▶ tx-sync-jobs-dlq (durable)
```

The worker declares this topology on startup via `assertTransactionSyncTopology` from `@enterprise-sync/shared`. Event payload (`SyncJobPayload`):

| Field | Required | Notes |
| --- | --- | --- |
| `jobId` | **yes** | UUID. Primary key `IntegrationJob.id`. |
| `objectKey` | **yes** | S3 object key (`tenants/<tenantId>/transactions/<jobId>/<safeName>`). Must start with `tenants/<tenantId>/transactions/<jobId>/`, include a filename, and contain no `..` or `\`. |
| `bucket` | no | Falls back to `S3_BUCKET_NAME`. |
| `expectedHash` | **yes** | SHA-256 of the file; used for PostgreSQL deduplication and the Redis lock key. |
| `correlationId` | **yes** | Propagated into `nestjs-cls` (`correlation.util.ts`) and added to every log line. |
| `tenantId` | **yes** | Tenant scope for DB records, S3 prefix validation, and Redis lock key. |
| `messageId` | no | Informational. |
| `uploadedAt` | no | Informational ISO timestamp. |

Invalid or missing fields are treated as fatal errors and route the message to `tx-sync-jobs-dlq`.

## Processing flow

1. Extract `x-correlation-id` (or fall back to `payload.correlationId` / generated UUID) and enter `nestjs-cls` scope via `runWithCorrelationId`.
2. Validate the message payload with Zod (`jobId` UUID, `objectKey` prefix, required fields).
3. Acquire the Redis lock `integration:tx-sync:lock:<tenantId>:<expectedHash>` using `SET key <uuid-token> EX 300 NX` (`LOCK_TTL_SECONDS = 300`).
   - `ACQUIRED`: proceed with token ownership.
   - `COLLISION`: wait 1 s and `nack(msg, false, true)` to requeue.
4. Check PostgreSQL (`findActiveDuplicateJob`) for another `PENDING`, `PROCESSING`, or `COMPLETED` job with the same `(tenantId, expectedHash)`. If found, mark the duplicate `FAILED`, delete its redundant S3 object, release the lock via Lua, and `ack`.
5. Upsert `IntegrationJob` (`id = jobId`) to `PROCESSING` (no-op if already `COMPLETED`).
6. Open a `GetObject` stream from MinIO/S3 and iterate lines with `readline` (CRLF aware, blank lines skipped).
7. For every line: parse JSON, validate with `RawTransactionSchema`, mask accounts, and buffer into a batch. Invalid lines log only their line number (no PII) and increment `skippedCount` (poison-pill isolation).
8. Flush every `BATCH_SIZE` rows via `createMany({ skipDuplicates: true })`; duplicates skipped by DB constraints also increment `skippedCount`.
9. Mark `IntegrationJob` as `COMPLETED` with `processedCount` and `skippedCount`, release the Redis lock via the Lua compare-and-delete script (`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`), and `ack` the message.

### Error handling

- Transient errors (`ECONNREFUSED`, `ETIMEDOUT`, `ENOTFOUND`, generic transient errors) on first delivery release the lock, wait 1 s, and `nack(msg, false, true)` (requeue).
- Fatal errors and already-redelivered messages mark `IntegrationJob` as `FAILED`, release the lock, and `nack(msg, false, false)` (route to `tx-sync-jobs-dlq`).
- Fatal errors include `SyntaxError`, invalid JSON/schema, `NoSuchKey` / `NoSuchBucket` / `NotFound` / HTTP `403` or `404`, `ZodError`, and Prisma validation/UUID errors.
- If `releaseLock` fails after `IntegrationJob` is already marked `COMPLETED`, a warning is logged and the job is **not** reverted to `FAILED` or sent to DLQ.
- On `SIGTERM`, the consumer cancels its consumer tag, waits up to 15 s for the active message to finish, then closes the channel and connection.

## PII masking

`maskAccount` strips all whitespace (leading, trailing, and internal via `.replace(/\s+/g, '')`) and masks according to the normalized length:

- `length <= 8` → `******`
- `9..11` characters → `******<last4>`
- `>= 12` characters → `<first2>******<last4>`

```text
PL12345678901234567890123456 → PL******3456
PL 1234 5678 9012 3456       → PL******3456
DE89370400440532013000       → DE******3000
12345678901                  → ******8901
12345678                     → ******
```

Masked values are the only ones persisted to `TransactionLog`. `senderName` and `receiverName` are never stored.

## Persistence model

```prisma
enum JobStatus {
  PENDING
  PROCESSING
  COMPLETED
  FAILED
}

model IntegrationJob {
  id             String    @id @default(uuid()) @db.Uuid
  tenantId       String
  expectedHash   String?
  status         JobStatus @default(PENDING)
  processedCount Int       @default(0)
  skippedCount   Int       @default(0)
  createdAt      DateTime  @default(now())
  updatedAt      DateTime  @updatedAt

  transactions TransactionLog[]

  @@index([tenantId, createdAt])
}

model TransactionLog {
  id              String         @id @default(uuid()) @db.Uuid
  jobId           String         @db.Uuid
  transactionId   String
  amount          Decimal        @db.Decimal(18, 2)
  currency        String
  senderAccount   String
  receiverAccount String
  timestamp       DateTime

  job IntegrationJob @relation(fields: [jobId], references: [id], onDelete: Cascade)

  @@unique([jobId, transactionId])
}
```

In addition, the SQL migrations define a partial unique index `IntegrationJob_tenantId_expectedHash_active_key` on `("tenantId", "expectedHash")` where `"expectedHash" IS NOT NULL AND status IN ('PENDING', 'PROCESSING', 'COMPLETED')`. `@@unique([jobId, transactionId])` plus `skipDuplicates: true` makes batch retries idempotent.

## Configuration

Variables are loaded from `.env` at the repository root (or `apps/integration-worker/.env`) and validated with Zod (`src/config/env.validation.ts`). See the [root configuration table](../../README.md#configuration) for the shared list.

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `NODE_ENV` | no | `development` | `development`, `production`, or `test`. |
| `WORKER_PORT` | no | `3001` | HTTP port for health probes. |
| `DATABASE_URL` | **yes** | — | PostgreSQL connection string. |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | no | `localhost` / `5672` | Broker address. |
| `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` | **yes** | — | Broker credentials from `.env`. |
| `RABBITMQ_VHOST` | no | `/` | Encoded into AMQP URL when not `/`. |
| `REDIS_HOST` / `REDIS_PORT` | no | `localhost` / `6379` | Lock storage and readiness checks. |
| `REDIS_PASSWORD` | no | empty | Optional Redis password. |
| `REDIS_DB` | no | `0` | Lock database index. |
| `BATCH_SIZE` | no | `1000` | Rows per `createMany` batch. |
| `S3_ENDPOINT_URL` | **yes** | — | MinIO or S3 endpoint. |
| `S3_REGION` | **yes** | — | S3 region identifier. |
| `S3_BUCKET_NAME` | **yes** | — | Bucket fallback when event `bucket` is omitted. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | no | empty | Fall back to `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`. |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | conditional | — | Required when AWS credentials are not set. |

Redis lock TTL is defined in `src/redis/redis.constants.ts`:

- `LOCK_TTL_SECONDS = 300` (5-minute processing lock released via Lua script upon completion/failure).

## Running locally

Start the full stack with `bash start-dev.sh` as described in the [root README](../../README.md#quick-start). To run only this service after the infrastructure is up:

```bash
pnpm --filter integration-worker prisma:generate
pnpm --filter integration-worker prisma:migrate
pnpm --filter "@enterprise-sync/shared" build
pnpm --filter integration-worker start:dev
```

PostgreSQL, RabbitMQ, Redis, and MinIO (with `S3_BUCKET_NAME` initialized) must be reachable.

## Health probes

| Endpoint | Checks |
| --- | --- |
| `GET /health/liveness` | Process availability. Always `{ "status": "ok", "timestamp": "..." }`. |
| `GET /health/readiness` | RabbitMQ connection, PostgreSQL `SELECT 1`, and Redis `PING` (with 2 s timeout). Returns `503` with `details` when any check fails. |

## Tests

```bash
# Typecheck and lint
pnpm --filter integration-worker exec tsc --noEmit
pnpm --filter integration-worker lint

# Unit tests
pnpm --filter integration-worker test

# Coverage report
pnpm --filter integration-worker test:cov

# E2E tests (Docker infrastructure + Prisma migrations required)
pnpm --filter integration-worker test:e2e
```

- `test` runs Jest unit tests in `src/**/*.spec.ts` (`AppLogger`, `RabbitMQConsumerService`, `RedisLockService`, `TransactionProcessorService`, `HealthController`, `validateEnv`) in isolation.
- `test:e2e` boots `AppModule`, tests full NDJSON processing, empty files, poison-pill isolation, duplicate transaction skipping, missing S3 object DLQ routing (`NoSuchKey`), and both health probes.

E2E prerequisites:

1. Start Docker infrastructure (`docker compose up -d`).
2. Apply migrations: `pnpm --filter integration-worker prisma:migrate`.
3. Ensure ports `5432`, `5672`, `6379`, and `9000` are available with local credentials (`admin` / `password`).

E2E is **destructive**: it clears `TransactionLog` and `IntegrationJob`, flushes Redis DB `0`, and purges `tx-sync-jobs-v2` and `tx-sync-jobs-dlq` before each test.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Startup fails: `DATABASE_URL` / S3 config missing | Fill in the required variables from `.env.example`. |
| Readiness returns `503` | Inspect `details` (`rabbitmq`, `database`, `redis`) to see which dependency failed or timed out. |
| Job stays `PROCESSING` | The message was requeued after a transient error, or a previous consumer crashed before the 300 s Redis lock TTL expired. |
| Job ends `FAILED` and `tx-sync-jobs-dlq` grows | Invalid payload, `NoSuchKey`, or repeated transient failures. Inspect the DLQ message and object key. |
| No rows persisted but the job completed | All lines failed Zod validation and were skipped as poison pills. Check worker warnings for line numbers; record contents are intentionally omitted. |
