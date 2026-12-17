# Enterprise Sync

Event-driven monorepo for high-throughput, memory-safe synchronization of large transaction datasets into PostgreSQL.

A client uploads a large NDJSON file to the API Gateway, which verifies uniqueness in PostgreSQL, streams the file directly to object storage (MinIO/S3), inserts a `PENDING` job record, and publishes a single event. A background worker consumes that event, acquires a short-lived Redis concurrency lock, streams the file back line by line, validates and masks the records, and persists them in batched PostgreSQL transactions. All streaming is constant-memory: files are never fully buffered in RAM.

## Architecture

```text
Client ─ HTTP ─▶ api-gateway ─ stream (Busboy) ─▶ MinIO (S3)
                     │   │
                     │   └─▶ PostgreSQL (IntegrationJob deduplication & status)
                     │
                     │ publish event (jobId)
                     ▼
              RabbitMQ (topic exchange: integration.events, queue: tx-sync-jobs-v2)
                     │
                     ▼
             integration-worker ─ stream (readline) ─▶ MinIO
                     │
                     ├─▶ Redis (EX 300 + Lua distributed lock)
                     └─▶ PostgreSQL (Prisma, batched TransactionLog + IntegrationJob)
```

### Packages

| Package | Description |
| --- | --- |
| `apps/api-gateway` | NestJS HTTP entry point: JWT auth + RBAC, Busboy streaming uploads to MinIO, streaming SHA-256 integrity check, PostgreSQL upload deduplication & status lookup (`GET /api/sync-transactions/:jobId`), RabbitMQ publishing, Redis rate limiting, health probes. |
| `apps/integration-worker` | NestJS background worker: RabbitMQ consumer, Redis `EX 300` + Lua distributed lock, streaming NDJSON parsing, Zod validation + PII masking, batched Prisma persistence, DLQ / poison-pill handling, graceful shutdown, health probes. |
| `libs/shared` | Shared TypeScript library (`AppLogger`, `AppLoggerModule`, `SyncJobPayload`, correlation-ID helpers, and RabbitMQ topology assertion) used by both services. |

### Tech stack

NestJS · TypeScript · pnpm workspaces · PostgreSQL + Prisma (`pg` + `@prisma/adapter-pg`) · RabbitMQ (`amqplib`) · Redis (`ioredis`) · MinIO / S3 · Zod · Docker Compose

## Requirements

- Node.js 20.19 or newer (see `engines` in `package.json`).
- pnpm 10 or newer.
- Docker with the Compose v2 plugin.
- On Windows: Git Bash or WSL for `start-dev.sh`, or the PowerShell steps below.

## Quick start

```bash
pnpm install
bash start-dev.sh
```

The `start-dev.sh` script:

1. Creates `.env` from `.env.example` when it does not exist.
2. Starts PostgreSQL, Redis, RabbitMQ, MinIO, and the one-shot `minio-init` container with Docker Compose and waits until all health checks pass.
3. Runs `prisma generate` and `prisma migrate deploy` (`prisma:migrate`) to apply SQL migrations including the partial unique deduplication index.
4. Builds `@enterprise-sync/shared`.
5. Starts the shared watcher, `api-gateway`, and `integration-worker` in watch mode.

The script keeps running because both services run in watch mode. Use `Ctrl+C` to stop them.

### Storage bucket initialization

`docker-compose.yml` includes a one-shot `minio-init` container (`pgsty/silo`) that waits until `minio` is healthy and automatically creates the bucket defined in `S3_BUCKET_NAME` (default `transactions-bucket`) via `mc mb --ignore-existing`. In production environments outside Docker Compose, ensure the bucket configured in `S3_BUCKET_NAME` already exists before starting the services.

### PowerShell equivalent (Windows native)

```powershell
pnpm install
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose up -d
docker compose ps
pnpm --filter integration-worker prisma:generate
pnpm --filter integration-worker prisma:migrate
pnpm --filter "@enterprise-sync/shared" build
pnpm --parallel --filter "@enterprise-sync/shared" --filter "api-gateway" --filter "integration-worker" start:dev
```

Wait until `docker compose ps` reports `postgres`, `redis`, `rabbitmq`, and `minio` as healthy (and `minio-init` exited `0`) before starting the Node processes.

### Local endpoints

| Service | URL | Notes |
| --- | --- | --- |
| API Gateway | <http://localhost:3000> | Public REST API and health probes. |
| Integration Worker | <http://localhost:3001> | Dedicated HTTP port for K8s health probes. |
| RabbitMQ Management | <http://localhost:15672> | Default login: `admin` / `password`. |
| MinIO Console | <http://localhost:9001> | Default login: `admin` / `password`. |

## End-to-end upload walkthrough

This section serves as the single source of truth for the end-to-end data flow. Service READMEs link here directly.

### 1. Generate a dummy NDJSON file

```bash
node generate-dummy.js
```

The generator lives at the repository root (`generate-dummy.js`). It writes `dummy-400mb.ndjson` (~400 MB) to the root directory and outputs its SHA-256 hash. The file is git-ignored. To modify the size, adjust `SIZE_IN_MB` in the script.

### 2. Obtain an access token

`AuthService` configures two tenant accounts (`tenant-a` / `EXPECTED_CLIENT_ID` authenticated against `DEV_SECRET_TOKEN`, and `tenant-b` authenticated against `DEV_USER_SECRET_TOKEN`—default `dev-user-secret-token`, required in production):

| `clientId` | Secret env var | `tenantId` in JWT | `role` in JWT | Allowed operations |
| --- | --- | --- | --- | --- |
| `tenant-a` (or `EXPECTED_CLIENT_ID`, default `admin-client`) | `DEV_SECRET_TOKEN` | `tenant-a` | `admin` | Upload NDJSON (`POST /api/sync-transactions`) and inspect `tenant-a` jobs (`GET /api/sync-transactions/:jobId`). |
| `tenant-b` | `DEV_USER_SECRET_TOKEN` | `tenant-b` | `user` | Read-only role: `403 Forbidden` on `POST /api/sync-transactions`; `GET /api/sync-transactions/:jobId` returns only `tenant-b` jobs (`404` for other tenants). |

Login as `tenant-a` (`admin`):

```bash
curl -X POST http://localhost:3000/auth/login \
  -H "Content-Type: application/json" \
  -d '{"clientId":"tenant-a","clientSecret":"dev-secret-token"}'
```

The returned JWT is valid for 1 hour.

### 3. Upload the file and schedule synchronization

Replace `<ACCESS_TOKEN>` and `<SHA256_HASH>` with the values from steps 1 and 2. `tenantId` is extracted strictly from the verified JWT payload—do **not** send an `X-Tenant-ID` header.

```bash
curl -X POST http://localhost:3000/api/sync-transactions \
  -H "Authorization: Bearer <ACCESS_TOKEN>" \
  -H "X-Correlation-ID: 123e4567-e89b-12d3-a456-426614174000" \
  -H "X-Expected-Hash: <SHA256_HASH>" \
  -F "file=@dummy-400mb.ndjson;type=application/x-ndjson"
```

| Input | Required | Notes |
| --- | --- | --- |
| `Authorization: Bearer <token>` | **yes** | JWT with the `admin` role (`tenantId` is taken from the token). |
| `X-Expected-Hash` | **yes** | SHA-256 hex string of the exact uploaded bytes (`sha256:` prefix is accepted and stripped). |
| `X-Correlation-ID` | no | Custom tracing ID (`^[a-zA-Z0-9._-]{1,128}$`); generated via `crypto.randomUUID()` when omitted or invalid. |
| `file` (multipart field) | **yes** | Exactly one file, max 2 GB, MIME type `application/x-ndjson`, `application/json`, or `application/octet-stream`. |

Expected response: `202 Accepted`.

```json
{
  "status": "accepted",
  "jobId": "11111111-1111-4111-8111-111111111111",
  "correlationId": "123e4567-e89b-12d3-a456-426614174000"
}
```

Uploading the same file hash again for the same tenant while a `PENDING`, `PROCESSING`, or `COMPLETED` job exists returns `409 Conflict` with the existing `jobId`.

### 4. Poll job status via API

```bash
curl http://localhost:3000/api/sync-transactions/<JOB_ID> \
  -H "Authorization: Bearer <ACCESS_TOKEN>"
```

Expected response (`200 OK`):

```json
{
  "jobId": "11111111-1111-4111-8111-111111111111",
  "status": "COMPLETED",
  "processedCount": 1200000,
  "skippedCount": 0,
  "createdAt": "2026-12-15T09:00:00.000Z",
  "updatedAt": "2026-12-15T09:00:12.000Z"
}
```

Querying with a `tenant-b` token for a `tenant-a` job returns `404 Not Found` (BOLA isolation).

### 5. Verify processing

- **Gateway log:** `Event successfully published to the broker for job: <jobId>`.
- **Worker log:** `Processing job: jobId=<jobId>` followed by `Job completed successfully`.
- **PostgreSQL:**

```sql
SELECT id, "tenantId", status, "processedCount", "skippedCount", "createdAt"
FROM "IntegrationJob"
ORDER BY "createdAt" DESC
LIMIT 5;

SELECT "transactionId", "senderAccount", "receiverAccount", amount, currency
FROM "TransactionLog"
ORDER BY "transactionId"
LIMIT 10;
```

- **MinIO Console:** Object stored under `tenants/<tenantId>/transactions/<jobId>/<filename>` in `S3_BUCKET_NAME`.
- **RabbitMQ Management:** `tx-sync-jobs-v2` and `tx-sync-jobs-dlq` are empty (all messages processed and acknowledged).

Account numbers are masked before persistence (`PL******3456`). See [`apps/integration-worker/README.md`](apps/integration-worker/README.md#pii-masking) for the masking rules.

## Configuration

Copy [`.env.example`](.env.example) to `.env` and adjust the values. Both services validate environment variables at startup using Zod (`env.validation.ts`). The default credentials in `.env.example` are for local development only and must never be used in production.

| Variable | Used by | Default | Notes |
| --- | --- | --- | --- |
| `COMPOSE_PROJECT_NAME` | Docker Compose | `enterprise_sync` | Container and network name prefix. |
| `NODE_ENV` | both services | `development` | `development`, `production`, or `test`. |
| `PORT` | api-gateway | `3000` | HTTP port. |
| `WORKER_PORT` | integration-worker | `3001` | Health probe HTTP port. |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | postgres | from `.env.example` | Database bootstrap values. |
| `DATABASE_URL` | both services | — | **Required.** `postgresql://user:pass@host:5432/db`. |
| `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` | RabbitMQ, both services | — | **Required.** Broker credentials. |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | both services | `localhost` / `5672` | Broker host and port. |
| `RABBITMQ_VHOST` | both services | `/` | Encoded into AMQP URL when not `/`. |
| `REDIS_HOST` / `REDIS_PORT` | both services | `localhost` / `6379` | Throttler backend and distributed locks. |
| `REDIS_PASSWORD` | both services | empty | Optional Redis password. |
| `REDIS_DB` | both services | `0` | Redis database index (`>= 0`). |
| `BATCH_SIZE` | integration-worker | `1000` | Number of rows per `createMany` batch (`> 0`). |
| `S3_ENDPOINT_URL` | both services | — | **Required.** MinIO / S3 endpoint. |
| `S3_REGION` | both services | — | **Required.** S3 region identifier. |
| `S3_BUCKET_NAME` | both services, `minio-init` | — | **Required.** Target bucket name. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | both services | empty | Standard AWS IAM credentials; fall back to `MINIO_ROOT_*`. |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | MinIO, `minio-init`, S3 fallback | from `.env.example` | Required when `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` are omitted. |
| `DEV_SECRET_TOKEN` | api-gateway | — | **Required.** Compared against `clientSecret` for `tenant-a` (`admin`). |
| `DEV_USER_SECRET_TOKEN` | api-gateway | `dev-user-secret-token` (required in production) | Compared against `clientSecret` for `tenant-b` (`user`). |
| `JWT_SECRET` | api-gateway | — | **Required.** Min 16 chars (min 32 chars when `NODE_ENV=production`). |
| `EXPECTED_CLIENT_ID` | api-gateway | `admin-client` | Optional admin client ID alias for `tenant-a`. |
| `CORS_ORIGINS` | api-gateway | empty | Optional comma-separated list of allowed CORS origins. |

## Tests & verification

```bash
# Build shared library and generate Prisma Client
pnpm --filter "@enterprise-sync/shared" build
pnpm --filter integration-worker prisma:generate

# Typecheck and lint
pnpm --filter api-gateway exec tsc --noEmit
pnpm --filter integration-worker exec tsc --noEmit
pnpm -r lint

# Unit tests across workspace
pnpm -r test

# Code coverage reports
pnpm --filter api-gateway test:cov
pnpm --filter integration-worker test:cov

# E2E test suites (Docker infrastructure + Prisma migrations required)
pnpm --filter integration-worker prisma:migrate
pnpm --filter api-gateway test:e2e
pnpm --filter integration-worker test:e2e
```

| Suite | Scope | Requirements |
| --- | --- | --- |
| `api-gateway test` | Controller, service, repository, auth, interceptor, filter, throttler guard, health, and env validation unit tests. | None (runs in isolation). |
| `api-gateway test:e2e` | Health probes, JWT login, `401` checks, `403` RBAC (`tenant-b` upload), `POST -> GET` status cycle, `404` cross-tenant BOLA check, and `409` duplicate upload rejection. | PostgreSQL, RabbitMQ, Redis, and MinIO running (`AppModule` connects on init). |
| `integration-worker test` | Logger, consumer, Redis lock (`EX 300` + Lua), PII masking, Zod validation, poison-pill isolation, batch chunking, health, and env validation unit tests. | None (runs in isolation). |
| `integration-worker test:e2e` | Full flow: S3 stream → Zod validation → PII masking → Prisma batch persistence + empty/poison-pill/duplicate/DLQ cases + health probes. | Docker infrastructure running (`PostgreSQL`, `RabbitMQ`, `Redis`, `MinIO`) with migrations applied. |

Both E2E suites are **destructive** to local test state: they clear `IntegrationJob` (and `TransactionLog`), flush Redis DB `0`, and purge RabbitMQ queues before execution. Do not run them against shared environments.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| `Cannot find module ...\scripts\generate-dummy.js` | The generator script is located at the repository root. Run `node generate-dummy.js` directly. |
| `NoSuchBucket` on upload | Check `docker compose logs minio-init` or verify `S3_BUCKET_NAME` exists in MinIO. |
| `401 Invalid client credentials` | `clientId` must be `tenant-a` / `EXPECTED_CLIENT_ID` (with `DEV_SECRET_TOKEN`) or `tenant-b` (with `DEV_USER_SECRET_TOKEN`) in `.env`. |
| `403 Forbidden` on `POST /api/sync-transactions` | Authenticated user has role `user` (`tenant-b`). Login with `tenant-a` (or `EXPECTED_CLIENT_ID`) for `admin` upload access. |
| `409 Conflict` on upload | An active (`PENDING`/`PROCESSING`) or `COMPLETED` job already exists for this `(tenantId, expectedHash)`. Poll `GET /api/sync-transactions/:jobId` with the returned `jobId`. |
| `400 Checksum mismatch` | `X-Expected-Hash` does not match the computed SHA-256 of the uploaded bytes. |
| `503 System temporarily unavailable` | RabbitMQ publication failed; the S3 object and `PENDING` DB row were rolled back. |
| Readiness probe returns `503` | RabbitMQ, PostgreSQL, or Redis is unreachable. |
| `EADDRINUSE` | Port `3000` or `3001` is already in use by another process. |

## Further documentation

- [API Gateway](apps/api-gateway/README.md) — authentication, RBAC, streaming uploads, job status API, deduplication, and health probes.
- [Integration Worker](apps/integration-worker/README.md) — queue processing, Redis `EX 300` + Lua lock, validation, masking, persistence, and error handling.
- [Shared library](libs/shared/README.md) — `AppLogger`, `AppLoggerModule`, `SyncJobPayload`, and RabbitMQ topology utilities.
